# Usa uma imagem oficial do Python, baseada em Debian (slim-bookworm)
FROM python:3.11-slim-bookworm

# Define a variável de ambiente para que Python não crie arquivos .pyc
ENV PYTHONDONTWRITEBYTECODE 1
# Define a variável de ambiente para que stdout/stderr seja exibido imediatamente
ENV PYTHONUNBUFFERED 1

# Define o diretório de trabalho dentro do contêiner
WORKDIR /workspace

# Copia o arquivo requirements.txt para o contêiner
# e instala as dependências (mesmo que esteja vazio, garante que 'pip' esteja configurado)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# O Dev Container irá montar o seu workspace (incluindo csv2ofx.py) no /workspace.
# Não precisamos COPIAR o script aqui, apenas configurar o ambiente.

# O contêiner está pronto para ser iniciado.