import sys
import os
from .__version__ import __version__ as current_version
from packaging.version import Version
import requests
import json
import copy
import random
import pandas as pd
import numpy as np
import time
from datetime import datetime, timedelta

from utilskit import utils as u


def job(date_, now, system_path, data):

    # 결과용 변수 최초 세팅
    status, error_info, error_msg = 1, '', ''
    result_dict = {
        'start':None,
        'log_msg':'',
        "result":None
    }

    # ========================================================================
    # 내용
    try:
        """
        code
        """
        result = ""
    except Exception:
        status = 2
        error_info = u.get_error_info()
        error_msg = '진행 중 에러가 발생하였습니다.'
        return status, error_info, error_msg, result_dict
    
    # =========================================================================
    # 마무리
    result_dict["result"] = result
    status = 3
    return status, error_info, error_msg, result_dict