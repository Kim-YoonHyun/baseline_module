import sys
import os
import json
import pandas as pd


def main(date_, result_dict, log, i, total_len):
    
    # 결과 변수 꺼내기
    result = result_dict["result"]

    """
    결과 제어 코드
    """

    # 로그 기록
    log_string = f'{i:4d}/{total_len} {result}'
    log.info(log_string)

    

if __name__ == '__main__':
    main()