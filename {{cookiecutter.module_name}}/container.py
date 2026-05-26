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
from module import job
from module import resulting as res


# producer 와 consumer 로 구분하는 컨테이너 클래스 생성
class Container:
    def __init__(self, engine_, run_mode, env, role, module_path):
        self.engine_ = engine_
        self.run_mode = run_mode
        self.role = role 
        self.env = env
        
        # 작업 방어 로직용 변수 추가
        self.redis_conn = None   
        self.current_job_payload = None

        # 강제 종료시 프로그램이 그냥 죽지 않고 _graceful_shutdown 함수를 먼저 실행하도록 설정
        signal.signal(signal.SIGTERM, self._graceful_shutdown)
        signal.signal(signal.SIGINT, self._graceful_shutdown) 

        self._setup_environment(env, module_path)
        

    # ====================================================
    # 긴급 방어 로직: 파드가 꺼질 때 실행됨
    def _graceful_shutdown(self, signum, frame):
        print("\n🚨 [경고] 쿠버네티스(또는 사용자)로부터 종료 신호를 받았습니다! 시스템을 안전하게 정지합니다.")
        
        # 현재 손에 쥐고 있는 일거리가 있다면 Redis에 반납!
        if self.redis_conn and self.current_job_payload:
            data_id = self.current_job_payload.get('data_id')
            print(f"⚠️ 작업 중이던 [{data_id}] 데이터를 큐에 반납합니다...")
            
            # 1. 큐의 맨 뒤(rpush)가 아니라 맨 앞(lpush)에 넣어서 다음 작업자가 최우선으로 가져가게 함!
            self.redis_conn.lpush('job_queue', json.dumps(self.current_job_payload))
            
            # 2. 작업 중 명부에서 내 이름 지우기
            self.redis_conn.srem('working_buses', data_id)

            # [2.4.0] @done_log: 작업 중인 보드에서 긴급 정지 시 작업이 제외되는 로직 추가(`_graceful_shutdown`)
            # [추가] 실제 일하고 있는 보드(active_buses)에서도 내 이름 지우기!
            self.redis_conn.srem('active_buses', data_id)
            
            print(f"✅ [{data_id}] 반납 완료! 파드를 종료합니다.")
        else:
            print("✅ 현재 진행 중인 작업이 없습니다. 파드를 종료합니다.")
            
        sys.exit(0) # 반납을 마쳤으니 미련 없이 프로그램 완전 종료

    # ====================================================
    # [2.5.6] @done_log: 함수 `_setup_environment` 에서 module_path 인자 추가 및 self. 변수 제거
    def _setup_environment(self, env, module_path):
        """
        config 로드 및 각종 변수, config 설정값 검증 진행
        """
        # 기본 경로 설정
        src_path = module_path.parent
        self.system_path = src_path.parent
        
        # config 설정
        config_path = self.system_path / "configs" / env / "analy_config.ini"
        config = self._load_config(config_path)
        self._assign_variables(config)
        


    # ====================================================
    def _load_config(self, config_path):
        config = configparser.ConfigParser()
        if os.path.isfile(config_path):
            config.read(config_path)
        else:
            raise FileNotFoundError(f"설정파일 {config_path} 이 존재하지 않습니다.")
        return config

    # ====================================================
    def _assign_variables(self, config):
        """
        연산 config 전용 검증기
        """
        try:
            # run
            self.var1 = config.get('Run', 'var1')
            self.var2 = config.getint('Run', 'var2')
            self.var3 = config.getboolean('Run', 'var3')
        except (configparser.NoSectionError, configparser.NoOptionError) as e:
            raise ValueError(f"Config 필수 항목이 누락되었습니다: {e}")

    # ====================================================
    def run(self, log, testing_pin=None):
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
            # [2.5.7] @done_log: 현재 시간 추출을 위치별로 유동적으로 하도록 변경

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
                        log.info(f"[producer] {date_} {now} 작업 추출 시작")
                        self._run_producer(date_, now, log)
                        log.info(f'[producer] 작업 등록 완료. 컨테이너 종료.')
                        time.sleep(300)
                # k8s 기반 실행인 경우
                else:
                    date_now = tiu.get_now('년-월-일 시:분:초')
                    date_ = date_now.split(' ')[0]
                    now = date_now.split(' ')[1]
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
                date_now = tiu.get_now('년-월-일 시:분:초')
                date_ = date_now.split(' ')[0]
                now = date_now.split(' ')[1]
                
                # 무한 대기하며 큐에서 일이 떨어질 때마다 연산
                if self.engine_ in ["docker", "direct"]:
                    log.info(f"[consumer] {date_} {now} 작업자 생성")
                elif self.engine_ == "k8s":
                    log.info(
                        "[comsumer] 작업자 생성",
                        extra={
                            "date":date_,
                            "now":now
                        }
                    )
                self._run_consumer(testing_pin, log)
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
        
        # 운행중인 데이터 목록 추출 (기존 코드 그대로)
        data_id_list = [1, 2, 3]
        total_len = len(data_id_list)
        
        if self.engine_ in ["direct", "docker"]:
            log.info(f"[producer] 데이터 목록 {total_len} 추출")
        elif self.engine_ == "k8s":
            log.info(
                "[producer] 데이터 목록 추출", 
                extra={
                    "total_len":total_len
                }
            )

        # ==========================================
        # 작업이 남아있는지 확인
        queue_len = self.redis_conn.llen('job_queue')         # 아직 컨베이어 벨트에 남은 티켓 수
        working_len = self.redis_conn.scard('working_buses')  # 작업자들이 현재 붙잡고 연산 중인 티켓 수
        active_len = self.redis_conn.scard('active_buses')    # 현재 컨슈머가 들고 연산 중인 티켓 수 (추가)

        # # [좀비 방어 로직] 
        # # 대기 큐(job_queue)도 비었고, 일하는 컨슈머(active_buses)도 없는데 
        # # working_buses에만 값이 남아있다면 100% 좀비 상태
        # if queue_len == 0 and active_len == 0 and working_len > 0:
        #     if self.engine_ in ["direct", "docker"]:
        #         log.error(f"[Producer] 교착 상태 감지. {working_len}개의 좀비 작업을 강제 초기화합니다.")
        #     elif self.engine_ == "k8s":
        #         log.error("[producer] 교착 상태 감지 및 초기화", extra={"zombie_count": working_len})
            
        #     # 좀비 데이터 날려버리기
        #     self.redis_conn.delete('working_buses')
        #     working_len = 0 # 초기화 했으므로 0으로 만듦 (아래 로직 통과를 위해)
        
        # # [좀비 방어 로직2]
        # # 대기 큐(job_queue)가 비었다면, 이론적으로 active_len은 점차 줄어들어 0이 되어야 함
        # # queue_len이 0인데 특정 시간(예: 다음 스케줄 주기)이 지나도록 working_len이나 active_len이 
        # # 남아있다면 그것은 고스트(좀비) 데이터일 확률이 99%
        
        # # 가장 단순하고 확실한 방어: 큐가 비어있고, 이전 배치가 끝났어야 할 시간이라면 무조건 초기화
        # if queue_len == 0 and (working_len > 0 or active_len > 0):
        #      if self.engine_ in ["direct", "docker"]:
        #          log.error(f"[Producer] 교착 상태 감지. 대기 큐는 비었으나 잔류 작업 발견 (working: {working_len}, active: {active_len}). 모두 초기화합니다.")
        #      elif self.engine_ == "k8s":
        #          log.error("[producer] 교착 상태 감지 및 초기화", extra={"working_zombie": working_len, "active_zombie": active_len})
             
        #      self.redis_conn.delete('working_buses')
        #      self.redis_conn.delete('active_buses')
        #      working_len = 0
        #      active_len = 0

        # [좀비 방어 로직]
        # [안전한 좀비 방어 로직: 2-Strike 아웃 제도]
        # 큐는 비었는데 잔류 인원이 있는 경우 (정상적인 마지막 작업 처리 중 or 좀비)
        if queue_len == 0 and (working_len > 0 or active_len > 0):
            # Redis에 스트라이크 카운트 1 증가 (없으면 1로 생성됨)
            strike_count = self.redis_conn.incr('zombie_strike_count')
            
            # 2번 연속(예: 5분 주기라면 10분 경과) 같은 상태라면 좀비 확정!
            if strike_count >= 2:
                if self.engine_ in ["direct", "docker"]:
                    log.error(f"[Producer] 교착 상태 확정(Strike: {strike_count}). 잔류 작업(working: {working_len}, active: {active_len})을 초기화합니다.")
                elif self.engine_ == "k8s":
                    log.error("[producer] 교착 상태 감지 및 초기화", extra={"working_zombie": working_len, "active_zombie": active_len})
                
                # 좀비 찌꺼기 강제 청소
                self.redis_conn.delete('working_buses')
                self.redis_conn.delete('active_buses')
                self.redis_conn.delete('zombie_strike_count') # 카운트도 초기화
                working_len = 0
                active_len = 0
            else:
                # 1번째 발견 시: 정상적인 막바지 작업일 수 있으므로 봐줌
                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[Producer] 마지막 작업 처리 대기 중일 가능성 발견 (Strike: {strike_count}/2). 이번 스케줄은 Skip합니다.")
                return # 스킵
        else:
            # 상태가 정상(작업이 다 끝났거나, 큐에 아직 일이 많거나)이라면 스트라이크 초기화
            self.redis_conn.delete('zombie_strike_count')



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
            'error': 0
        }
        # Redis 해시(Hash)에 값 덮어쓰기
        self.redis_conn.hset('current_batch_stats', mapping=stats_mapping)
        
        # ==========================================
        # Redis 큐('job_queue')에 작업 티켓 밀어넣기
        for data_id in data_id_list:
            
            # working_buses 명부에 이 데이터가 없는 경우만 작업 큐에 추가
            # sismember는 Set에 값이 있으면 True, 없으면 False를 반환
            if not self.redis_conn.sismember('working_buses', data_id):

                # 작업자(Consumer)가 나중에 이 티켓을 주웠을 때 연산에 필요한 데이터
                job_payload = {"data_id": data_id, "date_": date_, "now": now}

                 # 컨베이어 벨트(job_queue)의 오른쪽 끝(rpush)에 티켓을 던짐
                """
                Redis 큐에는 단순한 텍스트 문자열만 들어갈 수 있음.
                기존의 변수 넘김과 다르게 메시지 형태로 전달해야하기에 json 문자열로 반환해서 밀어넣기
                밀어넣는 순간부터 해당 이름으로 바로 큐가 생성됨(python 변수 처럼 선언하는 과정 필요 X)
                """
                self.redis_conn.rpush('job_queue', json.dumps(job_payload))
                # 큐에 넣었으니 명부에도 등록! (sadd)
                self.redis_conn.sadd('working_buses', data_id)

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
    def _run_consumer(self, testing_pin, log):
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
                data_id = self.current_job_payload['data_id']

                # [2.5.7] @done_log: 작업자 시간을 그때그때 구하는 식으로 변경
                date_now = tiu.get_now('년-월-일 시:분:초')
                date_ = date_now.split(' ')[0]
                now = date_now.split(' ')[1]
                # producer_date = self.current_job_payload['date_'] # 반장이 작업 지시를 내린 날짜
                # producer_now = self.current_job_payload['now']    # 반장이 작업 지시를 내린 시간

                # [추가] 큐에서 일을 가져왔으니 '실제 작업 중(active_buses)' 전광판에 이름 올리기
                self.redis_conn.sadd('active_buses', data_id)

                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {data_id} 연산 시작")
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 연산 시작",
                        extra={"bus_id":data_id}
                    )
                job_start = time.time()
                
                # ================================================================
                # 특정 데이터 테스트 여부
                if testing_pin is not None:
                    if data_id != testing_pin:
                        continue

                # ================================================================
                # 분석 시작
                self.status = 1
                # [2.4.1] @done_log: job 의 입력 변수에 log 추가
                status, error_info, error_msg, result_dict = job.job(
                    date_=date_, 
                    now=now, 
                    system_path=self.system_path, 
                    data_id=data_id, 
                    log=log
                )
                # 해당 작업은 버스 큐에서 빼버리기
                self.redis_conn.srem('working_buses', data_id)

                # 연산이 끝났으니 '실제 작업 중(active_buses)' 전광판에서 이름 지우기
                self.redis_conn.srem('active_buses', data_id)

                # 주머니를 다시 비워줍니다. (다음 작업 직전에 꺼져도 반납할 게 없도록)
                self.current_job_payload = None

                # ================================================================
                # 분석중 에러가 발생한 경우
                if status == 2:
                    print(data_id)
                    # [2.4.9] @done_log: error_info 를 print 하지 않도록 변경
                    # print(error_info)
                    self.redis_conn.hincrby('current_batch_stats', 'error', 1)

                    # [2.4.2] @done_log: 에러로그 추가
                    if self.engine_ in ["direct", "docker"]:
                        log.info(f"[job] {data_id} 연산 중 에러 발생")
                        log.error(f"[job] {data_id}\n{error_info}")
                    elif self.engine_ == "k8s":
                        log.error(
                            "[job] 에러 발생",
                            extra={
                                "data_id":data_id,
                                "error_msg":error_msg,
                                "error_info":error_info
                            }
                        )
                    print('wait 5 seconds...')
                    time.sleep(5)
                    continue

                # ================================================================
                # 결과 제어
                # 갯수 세기
                self.redis_conn.hincrby('current_batch_stats', 'success', 1)

                # DB 적재
                if self.result2db:
                    res.main(
                        date_, result_dict, log,
                        *self.maria_vars
                    )

                # 진행률 계산 로직 추가
                total = int(self.redis_conn.get('total_target') or 0) # 전체 스케줄 목표량
                remains = self.redis_conn.llen('job_queue')           # 큐에 남은 대기량
                working = self.redis_conn.scard('working_buses')      # 자물쇠 명단 (대기+작업중)
                active = self.redis_conn.scard('active_buses')        # 실제 연산 중인 작업자 수
                done_count = total - remains - active # 완료된 갯수 = 총 목표량 - 대기량 - 현재 작업중인량
                
                jh, jm, js = tiu.time_measure(time.time() - job_start)

                # 결과 로깅
                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {data_id} 연산 완료. 소요 시간: {jm}분 {js}초 | 진행률: {done_count}/{total} | 대기 중: {remains} | 실제 작업 중: {active}")
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 연산 완료", 
                        extra={
                            "data_id": data_id, 
                            "total_target": total,
                            "done_count": done_count,
                            "queue_remains": remains, 
                            "working_lock_count": working, # 기존 자물쇠 갯수
                            "active_count": active,        # 실제 작업 갯수
                            "time": f"{jm}분 {js}초"
                        }
                    )
            except Exception as e:
                
                # [2.5.5] @done_log: 전체 except 에 좀비 방어 로직 추가
                # [추가/수정] 1. 안전하게 삭제할 bus_id 확보 (에러가 bus_id 정의 전에 났을 수도 있으므로)
                safe_data_id = None
                if getattr(self, 'current_job_payload', None):
                    safe_data_id = self.current_job_payload.get('data_id')
                
                # [추가/수정] 2. Redis 작업 명부에서 강제 삭제 (Redis 연결 에러로 인한 2차 뻗음 방지)
                if safe_data_id:
                    try:
                        self.redis_conn.srem('working_buses', safe_data_id)
                        self.redis_conn.srem('active_buses', safe_data_id)
                    except Exception as redis_e:
                        log.error(f"[consumer] 예외 처리 중 Redis 통신 에러 발생: {redis_e}")
                
                # [추가/수정] 3. 찌꺼기 페이로드 비우기
                self.current_job_payload = None


                # [2.5.7] @done_log: container error 기록시 온전한 에러메시지를 전부 기록하도록 수정
                if self.engine_ in ["direct", "docker"]:
                    log.info(f"[consumer] {data_id} 작업 생성 중 에러 발생")
                    e_info = u.get_error_info()
                    log.error(e_info)
                elif self.engine_ == "k8s":
                    log.info(
                        "[consumer] 에러", 
                        extra={
                            "data_id": data_id, 
                            "error_msg":"파드 생성 중 에러 발생",
                            "error_info":e
                        }
                    )
                continue