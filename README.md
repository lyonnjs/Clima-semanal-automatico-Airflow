🌦️ Projeto: Extração Semanal de Dados Climáticos com Airflow

Este projeto marca meu primeiro DAG desenvolvido no Apache Airflow, com o objetivo de automatizar a extração e organização de dados climáticos de forma semanal, utilizando a API da Visual Crossing.

🚀 Objetivo do Projeto

O propósito é criar um fluxo automatizado que:

Cria uma nova pasta semanalmente (com base na data de execução);

Realiza a extração dos dados climáticos da cidade de São Paulo;

Armazena os dados em arquivos .csv separados por tipo de informação.

⚙️ Tecnologias Utilizadas

Python 3

Apache Airflow

Pandas

Pendulum

dotenv

API Visual Crossing

🧩 Estrutura do DAG
Nome do DAG:

dados_climaticos

Agendamento:

Executa toda segunda-feira à meia-noite (schedule_interval='0 0 * * 1').

Etapas do Workflow:
1️⃣ Criação da Pasta Semanal
task_1 = BashOperator(
    task_id='cria_pasta',
    bash_command='mkdir -p "/home/aless/Documents/airflowalura/semana={{data_interval_end.strftime("%Y-%m-%d")}}"'
)


Cria uma nova pasta com o nome baseado na data final do intervalo (data_interval_end).

2️⃣ Extração dos Dados Climáticos
task_2 = PythonOperator(
    task_id='baixar_dados_climaticos',
    python_callable=extrair_dados_climaticos,
    op_kwargs={'data_interval_end': '{{ data_interval_end.strftime("%Y-%m-%d") }}'}
)


Consulta a API da Visual Crossing, baixando os dados para o período da semana.

Gera três arquivos CSV:

dados_climas_brutos.csv → todos os dados da API

temperaturas.csv → apenas temperaturas mínimas, médias e máximas

condicoes.csv → descrições e ícones do clima

📂 Estrutura de Saída

Cada semana é salva em um diretório separado:

/home/aless/Documents/airflowalura/
├── semana=2025-10-20/
│   ├── dados_climas_brutos.csv
│   ├── temperaturas.csv
│   └── condicoes.csv

🔑 Variáveis e Configuração

Antes de rodar o DAG, configure a variável de ambiente no arquivo .env:

VISUAL_CROSSING_API_KEY=SEU_TOKEN_AQUI

🗓️ Fluxo de Dependência
cria_pasta  →  baixar_dados_climaticos


A segunda tarefa só é executada após a criação da pasta semanal.

💡 Conclusão

Este DAG é um ótimo exemplo de automação de coleta de dados com Airflow, utilizando boas práticas como:

Organização de tarefas sequenciais;

Parametrização de datas;

Integração com APIs externas;

Geração estruturada de arquivos para análise posterior.

✍️ Autor: Layon Rojas
📅 Primeiro DAG criado com Airflow — Extração de dados climáticos semanal