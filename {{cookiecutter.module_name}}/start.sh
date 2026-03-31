#!/bin/bash

# conda 초기화 및 가상환경 활성화
source ~/miniconda3/etc/profile.d/conda.sh
conda activate <가상환경이름>

# 모듈 위치 이동
cd /path/to/system/src || exit 1

# 모듈 실행
# python -m analy_module.run > /dev/null 2>&1 &
python -m <module>.run