# -*- coding: utf-8 -*-
"""Conversor de Extratos CSV para o formato OFX (versão corrigida)."""

import argparse
import csv
import hashlib
import os
import sys
import html
from datetime import datetime
from dataclasses import dataclass
from textwrap import dedent
from typing import List, Optional, Tuple

# Mapeamento de colunas continua flexível
COLUMN_MAPPING = {
    'data': ['data', 'date'],
    'descricao': ['histórico', 'historico', 'descrição', 'descricao', 'description', 'memo'],
    'valor': ['valor', 'montante', 'amount', 'value'],
    'id_transacao': ['id', 'id da transação', 'id_da_transacao', 'checknum'],
    'bank_id': ['banco', 'bankid', 'código do banco', 'codigo_banco'],
    'agencia': ['agência', 'agencia'],
    'acct_id': ['conta', 'acctid', 'número da conta', 'numero_da_conta', 'cartão', 'cartao']
}

@dataclass
class Transaction:
    data: datetime
    descricao: str
    valor: float
    fitid: str
    id_transacao: Optional[str] = ""


class CsvToOfxConverter:
    """Converte um arquivo de extrato CSV para o formato OFX."""

    def __init__(self, input_path: str, account_type: str, delimiter: str = ';'):
        if not os.path.exists(input_path):
            raise FileNotFoundError(f"ERRO: O arquivo de entrada '{input_path}' não foi encontrado.")
        
        self.input_path = input_path
        self.output_path = os.path.splitext(input_path)[0] + '.ofx'
        self.account_type = account_type
        self.delimiter = delimiter
        
        self.transactions: List[Transaction] = []
        self.bank_id: Optional[str] = None
        self.acct_id: Optional[str] = None
    
    def _preprocess_and_load_csv(self) -> Tuple[List[str], List[str]]:
        """Lê e pré-processa as linhas do CSV, corrigindo quebras de linha."""
        with open(self.input_path, 'r', encoding='utf-8-sig') as f:
            lines = [line.strip() for line in f if line.strip()]

        if not lines:
            raise ValueError("Erro: Arquivo CSV está vazio.")
            
        header_line = lines[0]
        data_lines = lines[1:]
        
        corrected_lines = []
        for line in data_lines:
            if line.count(self.delimiter) < 2 and corrected_lines:
                parts = corrected_lines[-1].split(self.delimiter)
                parts[-2] = f"{parts[-2]} {line.split(self.delimiter)[0]}"
                corrected_lines[-1] = self.delimiter.join(parts)
            else:
                corrected_lines.append(line)
        
        return header_line.split(self.delimiter), corrected_lines

    def parse_transactions(self):
        """Analisa o conteúdo do CSV e popula a lista de transações."""
        header_original, processed_lines = self._preprocess_and_load_csv()
        header_search = [h.strip().lower() for h in header_original]
        
        field_map = {}
        for internal_name, possible_names in COLUMN_MAPPING.items():
            for candidate in possible_names:
                if candidate in header_search:
                    idx = header_search.index(candidate)
                    field_map[internal_name] = header_original[idx].strip()
                    break

        for required in ['data', 'descricao', 'valor']:
            if required not in field_map:
                raise ValueError(f"Coluna obrigatória '{required}' não encontrada no CSV.")

        reader = csv.DictReader(processed_lines, fieldnames=header_original, delimiter=self.delimiter)
        
        temp_transactions = []
        for i, row in enumerate(reader):
            try:
                data_str = row[field_map['data']]
                descricao_raw = row[field_map['descricao']]
                valor_str = row[field_map['valor']]
                
                valor_float = float(valor_str.replace(',', '.'))
                if self.account_type == 'credito':
                    valor_float = -valor_float

                descricao_limpa = html.escape(' '.join(descricao_raw.replace('*', '').split()))
                
                transaction_obj = Transaction(
                    data=datetime.strptime(data_str, '%d/%m/%Y'),
                    descricao=descricao_limpa,
                    valor=valor_float,
                    id_transacao=row.get(field_map.get('id_transacao')),
                    fitid=hashlib.md5(f"{data_str}{descricao_raw}{valor_str}{i}".encode()).hexdigest()
                )
                temp_transactions.append(transaction_obj)

                if i == 0:
                    bank_id = row.get(field_map.get('bank_id'))
                    agency = row.get(field_map.get('agencia'))
                    account = row.get(field_map.get('acct_id'))
                    self.bank_id = bank_id.strip() if bank_id else '000'
                    self.acct_id = f"{agency.strip()}-{account.strip()}" if agency and account else (account.strip() if account else 'NAO-DEFINIDA')

            except (ValueError, KeyError, IndexError) as e:
                print(f"Aviso: Ignorando linha mal formatada: {row}. Erro: {e}")
        
        self.transactions = sorted(temp_transactions, key=lambda t: t.data)
        
    def generate_ofx_file(self):
        """Gera o arquivo OFX com base nas transações processadas."""
        if not self.transactions:
            print("Nenhuma transação válida encontrada. Arquivo OFX não será gerado.")
            return

        ofx_datetime_format = "%Y%m%d120000[-3:BRT]"
        start_date = self.transactions[0].data.strftime(ofx_datetime_format)
        end_date = self.transactions[-1].data.strftime(ofx_datetime_format)

        header = dedent(f"""\
            OFXHEADER:100
            DATA:OFXSGML
            VERSION:102
            SECURITY:NONE
            ENCODING:UTF-8
            COMPRESSION:NONE
            OLDFILEUID:NONE
            NEWFILEUID:NONE

            <OFX>
              <SIGNONMSGSRSV1>
                <SONRS>
                  <STATUS>
                    <CODE>0</CODE>
                    <SEVERITY>INFO</SEVERITY>
                  </STATUS>
                  <DTSERVER>{end_date}</DTSERVER>
                  <LANGUAGE>POR</LANGUAGE>
                </SONRS>
              </SIGNONMSGSRSV1>
            """)

        if self.account_type == 'credito':
            acct_header = dedent(f"""\
              <CREDITCARDMSGSRSV1>
                <CCSTMTTRNRS>
                  <TRNUID>1</TRNUID>
                  <STATUS><CODE>0</CODE><SEVERITY>INFO</SEVERITY></STATUS>
                  <CCSTMTRS>
                    <CURDEF>BRL</CURDEF>
                    <CCACCTFROM><ACCTID>{self.acct_id}</ACCTID></CCACCTFROM>
            """)
            # BUG CORRIGIDO AQUI: </CREDITCARDMSGSRSV1>
            acct_footer = dedent("""\
                  </CCSTMTRS>
                </CCSTMTTRNRS>
              </CREDITCARDMSGSRSV1>
            """)
        else: # banco
            acct_header = dedent(f"""\
              <BANKMSGSRSV1>
                <STMTTRNRS>
                  <TRNUID>1</TRNUID>
                  <STATUS><CODE>0</CODE><SEVERITY>INFO</SEVERITY></STATUS>
                  <STMTRS>
                    <CURDEF>BRL</CURDEF>
                    <BANKACCTFROM>
                      <BANKID>{self.bank_id}</BANKID>
                      <ACCTID>{self.acct_id}</ACCTID>
                      <ACCTTYPE>CHECKING</ACCTTYPE>
                    </BANKACCTFROM>
            """)
            acct_footer = dedent("""\
                  </STMTRS>
                </STMTTRNRS>
              </BANKMSGSRSV1>
            """)

        tran_list_header = dedent(f"""\
                    <BANKTRANLIST>
                      <DTSTART>{start_date}</DTSTART>
                      <DTEND>{end_date}</DTEND>
            """)
        
        footer = dedent(f"""\
                    </BANKTRANLIST>
                    <LEDGERBAL>
                      <BALAMT>0.00</BALAMT>
                      <DTASOF>{end_date}</DTASOF>
                    </LEDGERBAL>
            {acct_footer.strip()}
            </OFX>
            """)
        
        with open(self.output_path, 'w', encoding='utf-8', newline='\r\n') as f:
            f.write(header)
            f.write(acct_header)
            f.write(tran_list_header)

            for t in self.transactions:
                tran_type = "CREDIT" if t.valor > 0 else "DEBIT"
                tran_date = t.data.strftime(ofx_datetime_format)
                # SYNTAXERROR CORRIGIDO AQUI
                valor_ofx = format(t.valor, ".2f").replace('.', ',')
                
                tran_entry = dedent(f"""\
                          <STMTTRN>
                            <TRNTYPE>{tran_type}</TRNTYPE>
                            <DTPOSTED>{tran_date}</DTPOSTED>
                            <TRNAMT>{valor_ofx}</TRNAMT>
                            <FITID>{t.fitid}</FITID>
                            <CHECKNUM>{t.id_transacao or ''}</CHECKNUM>
                            <MEMO>{t.descricao}</MEMO>
                          </STMTTRN>
                """)
                f.write(tran_entry)
            
            f.write(footer)
        
        print(f"Arquivo '{self.output_path}' gerado com sucesso com {len(self.transactions)} transações.")

def main():
    """Ponto de entrada principal para a execução do script."""
    parser = argparse.ArgumentParser(
        description="Converte um arquivo CSV (com cabeçalho) para o formato OFX.",
        epilog="Exemplos:\n"
               "  python csv2ofx.py extrato_banco.csv\n"
               "  python csv2ofx.py fatura_cartao.csv -c -d ,",
        formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument('arquivo_entrada', type=str, help='Nome do arquivo de entrada (.csv com cabeçalho).')
    
    parser.add_argument('-d', '--delimitador', choices=[',', ';'], default=';', help='Define o delimitador do CSV (padrão: ";").')
    
    group = parser.add_mutually_exclusive_group()
    group.add_argument('-c', '--credito', action='store_const', dest='tipo_conta', const='credito', help='Processar como Cartão de Crédito.')
    group.add_argument('-b', '--banco', action='store_const', dest='tipo_conta', const='banco', help='Processar como Conta Bancária.')
    
    args = parser.parse_args()
    account_type = args.tipo_conta or 'banco'
    
    if not args.arquivo_entrada.lower().endswith('.csv'):
        parser.error(f"O arquivo '{args.arquivo_entrada}' não parece ser um .csv.")

    try:
        print(f"Iniciando conversão de '{args.arquivo_entrada}' (delimitador: '{args.delimitador}', modo: '{account_type}')...")
        converter = CsvToOfxConverter(args.arquivo_entrada, account_type, args.delimitador)
        converter.parse_transactions()
        converter.generate_ofx_file()
        print("Processo finalizado.")
    except (FileNotFoundError, ValueError) as e:
        print(f"ERRO: {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()