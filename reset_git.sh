# 🚨 ATENÇÃO: isso vai apagar seu histórico Git local!
rm -rf .git

# Inicializar repositório Git
git init

# Adicionar todos os arquivos ao stage
git add .

# Commit inicial
git commit -m "Primeiro commit"

# Criar branch principal
git branch -M main

# Gerar chave SSH (caso não tenha)
ssh-keygen -t ed25519 -C "seu-email@example.com" -f ~/.ssh/id_ed25519 -N ""

# Iniciar ssh-agent e adicionar chave
eval "$(ssh-agent -s)"
ssh-add ~/.ssh/id_ed25519

# Mostrar chave pública para adicionar no GitHub
echo "📌 Copie essa chave e adicione no GitHub em Settings → SSH and GPG keys → New SSH key:"
cat ~/.ssh/id_ed25519.pub

echo "💡 Depois de adicionar a chave no GitHub, teste a conexão com:"
echo "ssh -T git@github.com"

# Adicionar remoto SSH
git remote add origin git@github.com:mpavesi/csv2ofx.git

# Push inicial
git push -u origin main
