# Projeto: Banvic

##  Descrição do projeto
Este projeto implementa um pipeline de dados utilizando Apache Airflow para extrair, e carregar  dados do banco de dados do Banvic e um arquivos CSV local para um Data Warehouse (PostgreSQL).

## Ferramentas utilizadas
- Docker    
- Airflow
- Postgre
- Python 3
- Vscode
- WSL (Ubuntu)

## Iniciando o projeto pelos Containers Docker
Para executar o do projeto, deve-se primeiro iniciar os containers, começando pelo do banvic depois o datawarehouse e por fim o container do airflow. Para iniciar cada container basta utilizar o comando 
```docker compose -f /caminho/docker-compose.yaml up -d``` ,  ou entrar na pasta onde está o arquivo yml e executar ```docker compose up -d.```

## Imagem do Airflow
Para o container do Airflow foi utilizado a imagem oficial e foram feitas alterações conforme fosse preciso, principalmente em relação aos volumes e conexões.

## Permisões 
Será necessário adicionar permissão para que o container datawarehouse tenha sucesso na conexão.
``` sudo chmod -R 777 desafio_ind```
## Conexões 
Para que os containers se comuniquem foi adicionado conexões entre eles por exemplo: 

No arquivo yml do Airflow
```
networks:
- airflow_network
- banvic_default
- datawerehouse_datawarehouse_network 
 ```
E na interface do airflow, uma conexão para o banvic e uma para o datawarehouse.

Conexão Banvic

![Conexão banvic](../desafio_ind/Imagens/conexao_banvic.png)

Conexão Datawarehouse

![Conexão datawarehouse](../desafio_ind/Imagens/conexao_datawarehouse.png)

## Conectando via terminal
Para conectar o banco banvic no terminal, deve-se entrar no container com seguinte comando:

```docker exec -it airflow-airflow-scheduler-1 bash```

Após entrar no container executar o seguinte comando e em seguida a senha: 
 ```psql -h banvic-db-1 -p 5432 -U data_engineer -d banvic ```

Senha:
```v3rysecur&pas5w0rd```

E depois o mesmo para o Container do dataware_house:

```docker exec -it data_warehouse bash ```

```psql -h data_warehouse -p 5432 -U data_engineer -d data_warehouse```

```senha123```


## Volumes
Para execução foi necessário dois volumes, um para o Datalake, e o outro para o arquivo transacoes.csv.

Tudo que será escrito no datalake passará por um volume dentro do container:
```
volumes:
../datalake:/opt/airflow/datalake
```
Para o arquivo transacoes.csv ser escrito no datalake e posteriormente no data warehouse, ele necessita de um volume dentro de um container

``` 
volumes:
   ..:/opt/airflow/Solucao 
```

## Dag
Foi utilizado uma Dag para o projeto, chamada de ```extracao_e_carregamento_dados``` está Dag foi responsável por orquestrar o todo o fluxo de extração e carregamento dos dados. A Dag é executada diariamente, fazendo um carregamento de dados desde o banco de origem até o data lake e em seguida para o data warehouse. A hora do agendamento na dag está registrado como 07:35 mas na verdade ele executará as 04:35, por conta do UTC o container interpreta 3 horas atrás, Apesar de ser uma unica dag ela é composta por quatro tasks.


### @Tasks

**exportar_tabela:**
- Extrai dados das tabelas do banco banvic.
- Salva cada tabela em formato csv no datalake.
- A task irá rodar para cada tabela do banco


**exportar_transacoes:**
- Copia o arquivo transacoes.csv do volume local para o datalake

**carregar_tabela_dw:**
- Le os csv's das tabelas exportadas no datalake.
- Cria as tabelas correspondentes no data warehouse se não existirem.
- Limpa os dados antigos e insere os novos.
- Assim como a task exportar_tabela esta também irá rodar para cada tabela exportada.

**carregar_transacoes_dw:**
- Le o csv transacoes.csv do datalake.
- Cria a tabela transacoes_dw no data warehouse se não existir
- Limpa e insere os dados da transação no DW.



## Resultados

- Containers Rodando:

![dockers](../desafio_ind/Imagens/dockers.png)


- Interface do airflow mostrando sucesso na execucao de todas as tasks:

![Execução Manual](../desafio_ind/Imagens/execucao_manual.png)




- Tabelas dentro do container Datawarehouse:

![Datawarehousel](../desafio_ind/Imagens/Datawarehouse.png)

