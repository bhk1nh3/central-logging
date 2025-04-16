# .bashrc

# Source global definitions
if [ -f /etc/bashrc ]; then
        . /etc/bashrc
fi

# Uncomment the following line if you don't like systemctl's auto-paging feature:
# export SYSTEMD_PAGER=

# User specific aliases and functions

# >>> conda initialize >>>
# !! Contents within this block are managed by 'conda init' !!
__conda_setup="$('/opt/cloudera/parcels/bdps_anaconda-2023.03-1-075232/bin/conda' 'shell.bash' 'hook' 2> /dev/null)"
if [ $? -eq 0 ]; then
    eval "$__conda_setup"
else
    if [ -f "/opt/cloudera/parcels/bdps_anaconda-2023.03-1-075232/etc/profile.d/conda.sh" ]; then
        . "/opt/cloudera/parcels/bdps_anaconda-2023.03-1-075232/etc/profile.d/conda.sh"
    else
        export PATH="/opt/cloudera/parcels/bdps_anaconda-2023.03-1-075232/bin:$PATH"
    fi
fi
unset __conda_setup
# <<< conda initialize <<<
export CONDA_USER="anu9rng"
export CONDA_PASS="AP6eY5xuhS1MqAdy5jedftw3ndQq7MHjXL8Rpb"

alias python=python3