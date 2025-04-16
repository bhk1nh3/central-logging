# .bash_profile

# Get the aliases and functions
if [ -f ~/.bashrc ]; then
        . ~/.bashrc
fi

# User specific environment and startup programs

PATH=$PATH:$HOME/.local/bin:$HOME/bin

export PATH
export HTTP_PROXY=http://localhost:3128
export FTP_PROXY=http://localhost:3128
export https_proxy=http://localhost:3128
export http_proxy=http://localhost:3128
export ALL_PROXY=http://localhost:3128
export no_proxy=localhost,
export HTTPS_PROXY=http://localhost:3128
export all_proxy=http://localhost:3128
export ftp_proxy=http://localhost:3128

alias python=python3

