from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd
import os

@dag(
    dag_id="extracao_e_carregamento_dados",
    start_date=datetime(2025, 9, 2),
    schedule="35 7 * * *",
    catchup=False
)
def tabelas_banvic():

    tabelas = [
        "agencias",
        "clientes",
        "colaborador_agencia",
        "colaboradores",
        "contas",
        "propostas_credito"
    ]
        
    @task
    def exportar_tabela(table_name: str, ds=None):
        hook = PostgresHook(postgres_conn_id='banvic_postgres')
        df = hook.get_pandas_df(f"SELECT * FROM {table_name}")
        path = f"/opt/airflow/datalake/{ds}/banvic"
        os.makedirs(path, exist_ok=True)
        df.to_csv(f"{path}/{table_name}.csv", index=False)
        return table_name


        # funcao para exportar o arquivo transacoes para o datalake
    @task
    def exportar_transacoes(ds=None):
        source_file = "/opt/airflow/Solucao/transacoes.csv"
        path = f"/opt/airflow/datalake/{ds}/csv"
        os.makedirs(path, exist_ok=True)
        df = pd.read_csv(source_file)
        csv_path = f"{path}/transacoes.csv"
        df.to_csv(csv_path, index=False)
        return csv_path


        # funcao que utiliza o hook para carregar as tabelas para o datawarehouse
    @task
    def carregar_tabela_dw(table_name: str, ds=None):
        hook = PostgresHook(postgres_conn_id='dw_postgres')
        path = f"/opt/airflow/datalake/{ds}/banvic/{table_name}.csv"
        df = pd.read_csv(path)

        columns = ", ".join([f"{col} TEXT" for col in df.columns])
        create_sql = f"CREATE TABLE IF NOT EXISTS {table_name}_dw ({columns});"
        hook.run(create_sql)

        hook.run(f"TRUNCATE TABLE {table_name}_dw;")

        hook.insert_rows(
            table=f"{table_name}_dw",
            rows=df.values.tolist(),
            target_fields=df.columns.tolist()
        )

        # carregar o arquivo transacoes do volume para o datawarehouse
    @task
    def carregar_transacoes_dw(ds=None):
        hook = PostgresHook(postgres_conn_id='dw_postgres')
        path = f"/opt/airflow/datalake/{ds}/csv/transacoes.csv"
        df = pd.read_csv(path)

        columns = ", ".join([f"{col} TEXT" for col in df.columns])
        create_sql = f"CREATE TABLE IF NOT EXISTS transacoes_dw ({columns});"
        hook.run(create_sql)

        hook.run("TRUNCATE TABLE transacoes_dw;")

        hook.insert_rows(
            table="transacoes_dw",
            rows=df.values.tolist(),
            target_fields=df.columns.tolist()
        )

    tabelas_task = exportar_tabela.expand(table_name=tabelas)
    transacoes_task = exportar_transacoes()

    carregar_tabelas_dw = carregar_tabela_dw.expand(table_name=tabelas)
    carregar_tabelas_dw.set_upstream(tabelas_task)

    carregar_transacoes_dw = carregar_transacoes_dw()
    carregar_transacoes_dw.set_upstream(transacoes_task)

dag = tabelas_banvic()
