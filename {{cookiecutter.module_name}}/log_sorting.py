import sys
import os 
import warnings
warnings.filterwarnings('ignore')

import logie as lo


def main():
    module_path = os.path.dirname(os.path.abspath(__file__))
    # 실행
    lo.log_sort(os.path.join(module_path, "log", "normal", "analysis"))
    

if __name__ == "__main__":
    main()

