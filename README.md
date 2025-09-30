# Conversor de CSV para OFX

Este projeto é uma ferramenta de linha de comando, desenvolvida em Python, para converter extratos bancários e faturas de cartão de crédito do formato CSV para o formato OFX (Open Financial Exchange). O arquivo OFX gerado é compatível com a maioria dos softwares de gerenciamento financeiro, incluindo o Microsoft Money.

## Funcionalidades Principais

- **Conversão Flexível:** Processa tanto extratos de conta bancária quanto faturas de cartão de crédito.
- **Mapeamento Dinâmico de Colunas:** Lê a primeira linha (cabeçalho) do arquivo CSV para identificar automaticamente as colunas de data, valor, descrição, etc. Isso permite que a ordem e os nomes das colunas variem.
- **Extração Automática de Dados da Conta:** Identifica e extrai automaticamente o código do banco, agência e número da conta/cartão diretamente do conteúdo do CSV.
- **Correção de Fuso Horário:** Adiciona automaticamente o fuso horário de Brasília (GMT-3) às datas das transações, resolvendo o problema comum de as transações aparecerem com um dia a menos após a importação.
- **Filtragem de Transações:** Permite remover transações indesejadas do arquivo final com base em palavras-chave fornecidas via linha de comando.
- **Alta Compatibilidade:** Gera arquivos OFX com formato de data e codificação de caracteres (`cp1252`) otimizados para compatibilidade com softwares financeiros mais antigos.
- **Validação de Entrada:** Verifica se o arquivo de entrada existe e se possui a extensão `.csv`, fornecendo mensagens de erro claras.
- **Robustez:** Lida com particularidades de formatação de arquivos CSV, como quebras de linha no meio de uma transação e a presença de BOM (Byte Order Mark).

## Pré-requisitos

Para executar este projeto, você precisará de um ambiente com Python 3. A maneira recomendada de rodar esta aplicação é usando Docker e a extensão "Dev Containers" no Visual Studio Code, conforme a configuração já presente neste projeto.

1.  **Docker Engine:** [Link de Instalação](https://www.docker.com/)
2.  **Visual Studio Code:** [Link de Instalação](https://code.visualstudio.com/)
3.  **Extensão Dev Containers** para o VS Code (ID: `ms-vscode-remote.remote-containers`)

## Como Iniciar (Ambiente Recomendado)

1.  Abra a pasta raiz do projeto no Visual Studio Code.
2.  O VS Code detectará a configuração do Dev Container e sugerirá reabrir o projeto em um contêiner. Clique em **"Reopen in Container"**.
3.  Após o ambiente ser construído, um terminal do VS Code estará pronto para uso, já dentro do ambiente Linux configurado.

## Formato do Arquivo CSV de Entrada

Para que o conversor funcione corretamente, o arquivo de entrada deve ser um `.csv` com as seguintes características:

- **Delimitador:** As colunas devem ser separadas por ponto e vírgula (`;`).
- **Cabeçalho:** A **primeira linha** do arquivo deve ser um cabeçalho que nomeia cada coluna.
- **Campos Obrigatórios:** O cabeçalho deve conter, no mínimo, colunas para **data**, **descrição** e **valor**.
- **Campos Opcionais da Conta:** Para a extração automática, inclua colunas para o código do banco, agência e conta/cartão.

### Exemplo 1: Extrato de Conta Bancária (`extrato_banco.csv`)

```csv
Data;Histórico;Valor;Codigo_Banco;Agencia;Conta
10/09/2025;Pagamento recebido;-1200.00;341;1234;56789-0
11/09/2025;Compra online;75.50;341;1234;56789-0
O script irá identificar as colunas Codigo_Banco, Agencia e Conta, gerando um OFX com <BANKID>341</BANKID> e <ACCTID>1234-56789-0</ACCTID>.

Exemplo 2: Fatura de Cartão de Crédito (fatura_cartao.csv)
Snippet de código

Date;Description;Amount;Cartao
15/09/2025;Netflix;39.90;5555444433332222
16/09/2025;Restaurante;120.50;5555444433332222
17/09/2025;Estorno Compra;-50.00;5555444433332222
O script irá identificar a coluna Cartao e usá-la para o campo <ACCTID> no OFX. Note que os nomes das colunas ("Date", "Description", "Amount") são diferentes, mas o script os reconhece através do mapeamento interno.

Como Usar a Ferramenta
A ferramenta é executada via terminal. A estrutura básica do comando é:

Bash

python csv2ofx.py [OPÇÕES] arquivo_de_entrada.csv
Opções Disponíveis
Opção Curta	Opção Longa	Descrição
-b	--banco	(Padrão) Processa o arquivo como um extrato de conta bancária. Se nenhuma opção for fornecida, esta será a usada.
-c	--credito	Processa o arquivo como uma fatura de cartão de crédito (inverte o sinal dos valores de despesa para o padrão OFX).
-i	--ignorar	Ignora transações cuja descrição contenha qualquer uma das palavras-chave fornecidas. Aceita múltiplos valores.
-d	--delimitador	Define o caractere delimitador das colunas do CSV. Padrão: ";".
-h	--help	Exibe o conteúdo deste arquivo de ajuda e sai.


Exemplos de Uso
1. Converter um extrato de conta corrente (modo padrão)
Bash
python csv2ofx.py extrato_banco.csv

2. Converter uma fatura de cartão de crédito
Bash
python csv2ofx.py fatura_cartao.csv --credito

3. Converter um arquivo que usa vírgula (,) como delimitador
Bash
python csv2ofx.py -d ',' extrato_com_virgulas.csv

4. Converter um extrato, ignorando transações de IOF e TED
Bash
python csv2ofx.py extrato.csv --ignorar IOF TED

5. Converter ignorando uma descrição com espaços (use aspas)
Bash
python csv2ofx.py extrato.csv --ignorar "Saldo Anterior" "Transferência agendada"

6. Exibir a ajuda
Bash
python csv2ofx.py -h

Créditos e Autoria
Este projeto foi desenvolvido, sem conhecimento aprofundado na linguagem Python, contou com a assistência da Inteligência Artificial Gemini (modelo 1.5 Pro) como ferramenta de programação, depuração e aprendizado ao longo de todo o ciclo de desenvolvimento. O projeto serve como um exemplo prático de colaboração e desenvolvimento ágil, focado na resolução de um problema real.