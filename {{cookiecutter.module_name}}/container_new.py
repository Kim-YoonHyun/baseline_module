import sys
import os 
import json
import time
import configparser
import redis
# [2.1.0] @done_log: OS 신호 감지 라이브러리 signal 추가
import signal
from pathlib import Path

from utilskit import timeutils as tiu
from utilskit import utils as u
from utilskit import dbutils as dbu

import logie as lo
from analy_module.parameters import *
from analy_module import job
from analy_module import resulting as res


# [2.2.0] @done_log: json 화 로거를 쓰기 위한 함수 `setup_logger()` 추가. 향후 logie 모델에 추가될 것
# import logging
# from pythonjsonlogger import jsonlogger

# def setup_logger(name):
#     logger = logging.getLogger(name)
#     logger.setLevel(logging.INFO)

#     # 화면(Stdout)에 출력하는 핸들러 생성
#     logHandler = logging.StreamHandler()
    
#     # 💡 마법의 구간: 일반 텍스트 대신 JSON 형태로 출력하도록 포매터 지정
#     formatter = jsonlogger.JsonFormatter(
#         fmt='%(asctime)s %(levelname)s %(name)s %(message)s',
#         rename_fields={"asctime": "timestamp"}, # 이름을 예쁘게 바꿔줄 수도 있습니다
#         json_ensure_ascii=False
#     )
#     logHandler.setFormatter(formatter)
#     logger.addHandler(logHandler)
    
#     return logger



# [2.2.0] @done_log: 로그 방식을 쿠버네티스에서 연동되도록 json 화 진행
# [2.3.0] @done_log: engine 변수 추가
# producer 와 consumer 로 구분하는 컨테이너 클래스 생성
class Container:
    def __init__(self, engine_, run_mode, env, role):
        self.engine_ = engine_
        self.run_mode = run_mode
        self.role = role 
        # [2.4.1] @done_log: `Container` 클래스에 self.env 를 추가
        self.env = env
        
        # 작업 방어 로직용 변수 추가
        self.redis_conn = None   
        self.current_job_payload = None

        # 강제 종료시 프로그램이 그냥 죽지 않고 _graceful_shutdown 함수를 먼저 실행하도록 설정
        signal.signal(signal.SIGTERM, self._graceful_shutdown)
        signal.signal(signal.SIGINT, self._graceful_shutdown) 

        self._setup_environment(env)
        

    # ====================================================
    # 긴급 방어 로직: 파드가 꺼질 때 실행됨
    def _graceful_shutdown(self, signum, frame):
        print("\n🚨 [경고] 쿠버네티스(또는 사용자)로부터 종료 신호를 받았습니다! 시스템을 안전하게 정지합니다.")
        
        # 현재 손에 쥐고 있는 일거리가 있다면 Redis에 반납!
        if self.redis_conn and self.current_job_payload:
            bus_id = self.current_job_payload.get('bus_id')
            print(f"⚠️ 작업 중이던 버스 [{bus_id}] 데이터를 큐에 반납합니다...")
            
            # 1. 큐의 맨 뒤(rpush)가 아니라 맨 앞(lpush)에 넣어서 다음 작업자가 최우선으로 가져가게 함!
            self.redis_conn.lpush('job_queue', json.dumps(self.current_job_payload))
            
            # 2. 작업 중 명부에서 내 이름 지우기
            self.redis_conn.srem('working_buses', bus_id)

            # [2.4.0] @done_log: 작업 중인 보드에서 긴급 정지 시 작업이 제외되는 로직 추가(`_graceful_shutdown`)
            # [추가] 실제 일하고 있는 보드(active_buses)에서도 내 이름 지우기!
            self.redis_conn.srem('active_buses', bus_id)
            
            print(f"✅ [{bus_id}] 반납 완료! 파드를 종료합니다.")
        else:
            print("✅ 현재 진행 중인 작업이 없습니다. 파드를 종료합니다.")
            
        sys.exit(0) # 반납을 마쳤으니 미련 없이 프로그램 완전 종료

    # ====================================================
    # [2.4.0] @done_log: 함수 `_setup_environment` 에서 os.path.join 을 Path 로 변경
    def _setup_environment(self, env):
        """
        config 로드 및 각종 변수, config 설정값 검증 진행
        """
        # 기본 경로 설정
        self.module_path = Path(__file__).resolve().parent
        self.src_path = self.module_path.parent
        self.system_path = self.src_path.parent
        
        # config 설정
        config_path = self.system_path / "configs" / env / "analy_config.ini"
        config = self._load_config(config_path)
        self._assign_variables2(config)
        
        # 공용 ipconfig 설정
        system_parent_path = self.system_path.parent
        ipconfig = self._load_config(system_parent_path / 'ipconfig_cryp.ini')
        self._assign_variables1(system_parent_path, ipconfig)

    # ====================================================
    def _load_config(self, config_path):
        config = configparser.ConfigParser()
        if os.path.isfile(config_path):
            config.read(config_path)
        else:
            raise FileNotFoundError(f"설정파일 {config_path} 이 존재하지 않습니다.")
        return config

    # ====================================================
    def _assign_variables1(self, system_parent_path, config):
        """
        공용 config 전용 검증기
        """
        # 복호화 모듈 불러오기 (docker 호환 고려)
        try:
            sys.path.append(os.path.expanduser(system_parent_path))
            from cryptogram.decrypt import decrypt

            # influxdb
            in_host = decrypt(system_parent_path, config.get('InfluxDB', 'host'))
            in_port = decrypt(system_parent_path, config.get('InfluxDB', 'port'))
            in_token = config.get('InfluxDB', 'token')
            org = config.get('InfluxDB', 'org')
            bucket = decrypt(system_parent_path, config.get('InfluxDB', 'bucket'))
            self.influx_vars = (in_host, in_port, in_token, org, bucket)

            # mariadb
            ma_host = decrypt(system_parent_path, config.get('MariaDB', 'host'))
            # [2.4.0] @done_log: `_assign_variables1` 함수에 engine_ 과 env 에 따라 ma_host 를 minikube 전용으로 설정하는 논리 추가
            if self.engine_ == "k8s" and self.env == "dev":
                ma_host = "host.minikube.internal"
            ma_port = int(decrypt(system_parent_path, config.get('MariaDB', 'port')))
            ma_user = decrypt(system_parent_path, config.get('MariaDB', 'user'))
            ma_password = decrypt(system_parent_path, config.get('MariaDB', 'password'))
            ma_db_name = config.get('MariaDB', 'db_name')
            self.maria_vars = (ma_host, ma_port, ma_user, ma_password, ma_db_name)

        except (configparser.NoSectionError, configparser.NoOptionError) as e:
            raise ValueError(f"Config 필수 항목이 누락되었습니다: {e}")
        except ModuleNotFoundError as e:
            raise ValueError(f"복호화 모듈이 누락되거나 위치가 특정되지 않습니다.: {e}")
        
    # ====================================================
    def _assign_variables2(self, config):
        """
        연산 config 전용 검증기
        """
        try:
            # run
            self.test = config.getboolean('Run', 'test')
            self.push_example = config.getboolean('Run', 'push_example')
            self.result2db = config.getboolean('Run', 'result2db')
            self.random_rfid = config.getboolean('Run', 'random_rfid')
            self.danger2safe = config.getboolean('Run', 'danger2safe')
            self.scaling = config.getboolean('Run', 'scaling')
            self.scale_score = config.getint('Run', 'scale_score')
            # api
            self.api_token = config.get('Api', 'token')
            # resource
            self.checkcode_score_table = config.get('Resource', 'checkcode_score_table')
        except (configparser.NoSectionError, configparser.NoOptionError) as e:
            raise ValueError(f"Config 필수 항목이 누락되었습니다: {e}")

    # ====================================================
    def run(self, testing_pin=None):
        self.status = 0
        try:
            """
            모듈 연산 진행
            status
            0: 대기중
            1: 진행중
            2: 에러
            3: 정상 완료
            """
            # ================================================================
            # [2.4.0] @done_log: 로그 생성시 engine 에 따라 그 특징이 변경되는 논리 추가
            # 로그 파일 생성
            if self.engine_ == "k8s":
                log = lo.get_json_logger("analy_module")
            elif self.engine_ in ["docker", "direct"]:
                log_path = os.path.join(self.module_path, 'log', f'{self.run_mode}', self.role)
                log = lo.get_logger(
                    log_id='analy_module',
                    log_path=log_path,
                    log_name='total'
                )

            # ================================================================
            # 현재 시간 추출
            date_now = tiu.get_now('년-월-일 시:분:초')
            date_ = date_now.split(' ')[0]
            now = date_now.split(' ')[1]

            # ================================================================
            whole_start = time.time() 
            # producer 실행
            if self.role == 'producer':
                # 도커 또는 일반 실행인 경우
                if self.engine_ in ["docker", "direct"]:
                    # producer 작업 5분간 반복 스케줄링
                    while True:
                        date_now = tiu.get_now('년-월-일 시:분:초')
                        date_ = date_now.split(' ')[0]
                        now = date_now.split(' ')[1]
                        log.info(f"[producer]{date_} {now} 작업 추출 시작")
                        self._run_producer(date_, now, log)
                        log.info(f'[producer] 작업 등록 완료. 컨테이너 종료.')
                        time.sleep(300)
                # k8s 기반 실행인 경우
                else:
                    log.info(
                        "[producer] 작업 추출 시작",
                        extra={
                            "date":date_,
                            "now":now
                        }
                    )
                    self._run_producer(date_, now, log)
                    log.info(f'[producer] 작업 등록 완료. 컨테이너 종료.')
            # consumer 실행
            elif self.role == 'consumer':
                # 무한 대기하며 큐에서 일이 떨어질 때마다 연산
                if self.engine_ in ["docker", "direct"]:
                    log.info(f"[consumer] {date_} {now} 작업 대기")
                elif self.engine_ == "k8s":
                    log.info(
                        "[comsumer] 작업 대기 시작",
                        extra={
                            "date":date_,
                            "now":now
                        }
                    )
                self._run_consumer(testing_pin, date_, now, log)
        except Exception as e:
            self.status = 2
            error_info = u.get_error_info()
            error_msg = '컨테이너 에러 발생'
            return self.status, error_info, error_msg
    
        self.status = 3
        return self.status, "", ""

    # ====================================================
    # producer 전용 로직
    def _run_producer(self, date_, now, log):
        # 내부 Redis에 연결
        try:
            if self.engine_ in ["docker", "direct"]:
                redis_host = os.environ.get('REDIS_HOST', '127.0.0.1')
            elif self.engine_ == "k8s":
                redis_host = "redis-svc"
            self.redis_conn = redis.Redis(host=redis_host, port=6379, db=0, decode_responses=True)
            self.redis_conn.ping()  # 연결이 잘 되었는지 핑 테스트
        except Exception as e:
            if self.engine_ in ["docker", "direct"]:
                log.error(f"[producer] Redis 에 연결 실패")
            elif self.engine_ == "k8s":
                log.error(
                    "[producer] 에러",
                    extra={
                        "error_msg":"Redis 연결 실패",
                        "error_info":e
                    }
                )
            raise
        
        # 운행중인 버스 목록 추출 (기존 코드 그대로)
        query = "SELECT mt_id FROM anls_vhcl_stts_rt"
        bus_id_tuple = dbu.query2db(query, *self.maria_vars)
        bus_id_list = [x[0] for x in bus_id_tuple]
        bus_id_list.sort()
        total_len = len(bus_id_list)
        
        if self.engine_ in ["direct", "docker"]:
            log.info(f"[producer] 버스 목록 {total_len} 추출")
        elif self.engine_ == "k8s":
            log.info(
                "[producer] 버스 목록 추출", 
                extra={
                    "total_len":total_len
                }
            )

        # ==========================================
        # 작업이 남아있는지 확인
        queue_len = self.redis_conn.llen('job_queue')         # 아직 컨베이어 벨트에 남은 티켓 수
        working_len = self.redis_conn.scard('working_buses')  # 작업자들이 현재 붙잡고 연산 중인 티켓 수

        # 둘 중 하나라도 0보다 크면(일이 안 끝났으면) 바로 종료
        if queue_len > 0 or working_len > 0:
            if self.engine_ in ["direct", "docker"]:
                log.info(f"[Producer] 이전 배치가 아직 진행 중입니다. (작업 큐: {queue_len}개, 자물쇠 큐: {working_len}개)")
                log.info("[Producer] 이번 스케줄은 새 작업을 추가하지 않고 건너뜁니다 (Skip).")
            elif self.engine_ == "k8s":
                log.info(
                    "[producer] 작업 건너뜀",
                    extra={
                        "queue_len":queue_len,
                        "working_len":working_len
                    }
                )
            return 

        # count용 전광판
        stats_mapping = {
            'total': total_len,
            'success': 0,
            'error': 0,
            "drop":0,
            'off': 0
        }
        # Redis 해시(Hash)에 값 덮어쓰기
        self.redis_conn.hset('current_batch_stats', mapping=stats_mapping)
        
        # ==========================================
        # Redis 큐('job_queue')에 작업 티켓 밀어넣기
        for bus_id in bus_id_list:
            
            # working_buses 명부에 이 버스가 없는 경우만 작업 큐에 추가
            # sismember는 Set에 값이 있으면 True, 없으면 False를 반환
            if not self.redis_conn.sismember('working_buses', bus_id):

                # 작업자(Consumer)가 나중에 이 티켓을 주웠을 때 연산에 필요한 데이터
                job_payload = {"bus_id": bus_id, "date_": date_, "now": now}

                 # 컨베이어 벨트(job_queue)의 오른쪽 끝(rpush)에 티켓을 던짐
                """
                Redis 큐에는 단순한 텍스트 문자열만 들어갈 수 있음.
                기존의 변수 넘김과 다르게 메시지 형태로 전달해야하기에 json 문자열로 반환해서 밀어넣기
                밀어넣는 순간부터 해당 이름으로 바로 큐가 생성됨(python 변수 처럼 선언하는 과정 필요 X)
                """
                self.redis_conn.rpush('job_queue', json.dumps(job_payload))
                # 큐에 넣었으니 명부에도 등록! (sadd)
                self.redis_conn.sadd('working_buses', bus_id)

        # [2.4.0] @done_log: 전체 작업 갯수 표시용 보드 `total_target` 을 redis에 추가
        # 전체 작업 갯수 등록 대시보드
        self.redis_conn.set('total_target', total_len)

        # 종료
        if self.engine_ in ["direct", "docker"]:
            log.info(f"[Producer] {total_len}개의 작업을 전부 Redis 큐에 등록 완료")
        elif self.engine_ == "k8s":
            log.info(
                "[producer] Redis 큐 등록 완료",
                extra={
                    "total_len":total_len
                }
            )

    # ====================================================
    # 작업자 전용 로직
    def _run_consumer(self, testing_pin, date_, now, log):
        log.info("[consumer] 작업자 컨테이너 부팅 완료. 컨베이어 벨트(Redis) 연결을 시도합니다...")
        try:
            # 반장과 완벽하게 동일한 주소로 접속
            if self.engine_ in ["direct", "docker"]:
                redis_host = os.environ.get('REDIS_HOST', '127.0.0.1')
            elif self.engine_ == "k8s":
                redis_host = "redis-svc"
            self.redis_conn = redis.Redis(host=redis_host, port=6379, db=0, decode_responses=True)
            self.redis_conn.ping()
            log.info("[consumer] Redis 연결 성공. 일거리 대기를 시작.")
        except Exception as e:
            if self.engine_ in ["direct", "docker"]:
                log.info(f"[consumer] Redis 에 연결 실패하였습니다.")
            elif self.engine_ == "k8s":
                log.error(
                    "[consumer] 에러",
                    extra={
                        "error_msg":"Redis 연결 실패",
                        "error_info":e
                    }
                )
            raise 
        
        # 파드가 강제로 꺼질 때까지 무한루프
        while True:
            try:
                # blpop을 통해 데이터가 들어오는 순간 작업 캐치
                """
                job_queue에 데이터가 들어올 때까지 CPU를 전혀 쓰지 않고 대기
                데이터가 들어오는 순간 1개 작업을 캐치
                timeout=0은 영원히 기다림을 의미
                """
                # 5초 동안 일이 없으면 빠져나왔다가 다시 while문 처음으로 돌아감
                result = self.redis_conn.blpop('job_queue', timeout=5)

                # 일이 없으면 패스
                if not result:
                    continue
                queue_name, message = result

                # 💡 핵심: 꺼낼 때 내 주머니(클래스 변수)에 보따리를 넣어둡니다.
                self.current_job_payload = json.loads(message)
                bus_id = self.current_job_payload['bus_id']
                producer_date = self.current_job_payload['date_'] # 반장이 작업 지시를 내린 날짜
                producer_now = self.current_job_payload['now']    # 반장이 작업 지시를 내린 시간

                # [추가] 큐에서 일을 가져왔으니 '실제 작업 중(active_buses)' 전광판에 이름 올리기
                self.redis_conn.sadd('active_buses', bus_id)

                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {bus_id} 연산 시작")
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 연산 시작",
                        extra={"bus_id":bus_id}
                    )
                job_start = time.time()
                
                # ================================================================
                # 특정 데이터 테스트 여부
                if testing_pin is not None:
                    if bus_id != testing_pin:
                        continue

                # ================================================================
                # 분석 시작
                self.status = 1
                # [2.4.1] @done_log: job 의 입력 변수에 log 추가
                status, error_info, error_msg, result_dict = job.job(
                    date_=producer_date, 
                    now=producer_now, 
                    system_path=self.system_path, 
                    bus_id=bus_id, 
                    maria_vars=self.maria_vars, 
                    influx_vars=self.influx_vars, 
                    api_token=self.api_token,
                    cst_num=self.checkcode_score_table, 
                    danger2safe=self.danger2safe, 
                    scaling=self.scaling, 
                    scale_score=self.scale_score, 
                    random_rfid=self.random_rfid,
                    log=log
                )
                # @log 에러가 났든 아니든 일단 끝났으면 작업 자체를 큐에서 빼버리도록 수정
                # 해당 작업은 버스 큐에서 빼버리기
                self.redis_conn.srem('working_buses', bus_id)

                # [추가] 연산이 끝났으니 '실제 작업 중(active_buses)' 전광판에서 이름 지우기
                self.redis_conn.srem('active_buses', bus_id)

                # ================================================================
                # 분석중 에러가 발생한 경우
                if status == 2:
                    print(bus_id)
                    print(error_info)
                    self.redis_conn.hincrby('current_batch_stats', 'error', 1)

                    # [2.4.2] @done_log: 에러로그 추가
                    if self.engine_ in ["direct", "docker"]:
                        log.info(f"[job] {bus_id} 연산 중 에러 발생")
                        log.error(f"[job] {bus_id}\n{error_info}")
                    elif self.engine_ == "k8s":
                        log.error(
                            "[job] 에러 발생",
                            extra={
                                "bus_id":bus_id,
                                "error_msg":error_msg,
                                "error_info":error_info
                            }
                        )
                    print('wait 5 seconds...')
                    time.sleep(5)
                    continue

                # ================================================================
                # 결과 제어
                bus_num = result_dict['bus_num']
                ve_type = result_dict['ve_type']
                log_msg = result_dict['log_msg']
                stts_rt_dict = result_dict['stts_rt_dict']
                cntr_stts = stts_rt_dict['cntr_stts']
                vhcl_stts = stts_rt_dict['vhcl_stts']

                # 갯수 세기
                self.redis_conn.hincrby('current_batch_stats', 'success', 1)
                if str(cntr_stts) == "0":
                    self.redis_conn.hincrby('current_batch_stats', 'drop', 1)
                if str(vhcl_stts) == "0":
                    self.redis_conn.hincrby('current_batch_stats', 'off', 1)

                # DB 적재
                if self.result2db:
                    res.main(
                        date_, result_dict, log,
                        *self.maria_vars
                    )

                # 주머니를 다시 비워줍니다. (다음 작업 직전에 꺼져도 반납할 게 없도록)
                self.current_job_payload = None


                # 진행률 계산 로직 추가
                total = int(self.redis_conn.get('total_target') or 0) # 전체 스케줄 목표량
                remains = self.redis_conn.llen('job_queue')           # 큐에 남은 대기량
                working = self.redis_conn.scard('working_buses')      # 자물쇠 명단 (대기+작업중)
                active = self.redis_conn.scard('active_buses')        # 실제 연산 중인 작업자 수
                done_count = total - remains - active # 완료된 갯수 = 총 목표량 - 대기량 - 현재 작업중인량
                
                jh, jm, js = tiu.time_measure(time.time() - job_start)

                # 결과 로깅
                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {bus_id} 연산 완료. 소요 시간: {jm}분 {js}초 | 진행률: {done_count}/{total} | 대기 중: {remains} | 실제 작업 중: {active}")
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 연산 완료", 
                        extra={
                            "bus_id": bus_id, 
                            "total_target": total,
                            "done_count": done_count,
                            "queue_remains": remains, 
                            "working_lock_count": working, # 기존 자물쇠 갯수
                            "active_count": active,        # 실제 작업 갯수
                            "time": f"{jm}분 {js}초"
                        }
                    )
            except Exception as e:
                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {bus_id} 작업 생성 중 에러 발생")
                    log.error(e)
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 에러", 
                        extra={
                            "bus_id": bus_id, 
                            "error_msg":"파드 생성 중 에러 발생",
                            "error_info":e
                        }
                    )
                continue