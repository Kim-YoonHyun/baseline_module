import sys
import os 
import argparse
from pathlib import Path
import warnings
warnings.filterwarnings('ignore')

from utilskit import utils as u
import logie as lo

from module import container


# [2.5.6] @done_log: `run.py` 에서 오류가 났을 경우의 에러 로깅 로직 추가
# running 함수 내부 수정
def running(args):
    try:
        run_mode = args.run_mode
        env = args.env
        role = args.role # 추가
        engine_ = args.engine
        testing_pin = args.pin

        # [2.5.6] @done_log: 경로 인자 추가 
        # [2.5.6] @done_log: 로그 생성 위치를 container.py 에서 run.py 로 변경
        module_path = Path(__file__).resolve().parent

        # 로그 파일 생성
        if engine_ == "k8s":
            log = lo.get_json_logger("analy_module")
        elif engine_ in ["docker", "direct"]:
            log_path = str(module_path / 'log' / run_mode / role)
            log = lo.get_logger(
                log_id='analy_module',
                log_path=log_path,
                log_name='total'
            )
        else:
            raise KeyError(f"engine 인자값이 잘못입력되었습니다({engine_}). 'k8s', 'docker' ,'direct' 중 하나의 값을 입력해야합니다.\n")


        # 컨테이너 생성
        Container = container.Container(
            engine_=engine_,
            run_mode=run_mode,
            env=env,
            role=role,
            module_path=module_path
        )

        # 일반 실행
        if run_mode == 'normal':
            cont_status, cont_error_info, cont_error_msg = Container.run(
                log=log,
                testing_pin=testing_pin
            )
            if cont_status == 2:
                print(cont_error_info)
                print(cont_error_msg)

        # 스케줄러 방식 실행
        elif run_mode == 'schedule':
            from apscheduler.schedulers.background import BlockingScheduler

            # sched_mode = config.get('Run', 'sched_mode')
            if sched_mode == 'interval':
                sched = BlockingScheduler(timezone='Asia/Seoul')
                sched.add_job(container.main, 'interval', minutes=5, id='inter_0', 
                # sched.add_job(container.main, 'interval', seconds=5, id='inter_0', 
                            args=[run_mode])
            elif sched_mode == 'cron':
                # hh = config.get('Run', 'hh')
                # mm = config.get('Run', 'mm')
                # ss = config.get('Run', 'ss')
                sched.add_job(container.main, 'cron', hour=hh, minute=mm, second=ss, id='cron_0', 
                            args=[run_mode])
            else:
                print(f"Schedule mode '{sched_mode}' does not exist. Please choose one of: interval, cron")
                raise ValueError('스케줄 모드 설정 에러')
            sched.start()

        # Api 방식 실행
        elif run_mode == 'api':
            from fastapi import FastAPI
            from fastapi.middleware.cors import CORSMiddleware
            from fastapi.responses import JSONResponse
            from pydantic import BaseModel
            import uvicorn
            app = FastAPI(
                title="API title",
                version="0.1.0",
                # module_path='/path',
                description="""Markdown 문법 내용"""
            )
            app.add_middleware(
                CORSMiddleware,
                allow_origins=["*"],
                allow_credentials=True,
                allow_methods=["*"],
                allow_headers=["*"],
            )

            class Item(BaseModel):
                out_var1:int
                out_var2:int
            
            @app.post("/temp")
            async def run_api(item: Item):
                out_var1 = item.out_var1
                out_var2 = item.out_var2

                result_dict = container.main(
                    run_mode=run_mode,
                    out_var1=out_var1,
                    out_var2=out_var2
                )
                return JSONResponse(content=result_dict)
            
            uvicorn.run("run_api:app", host=host, port=port, reload=False)
        else:
            raise ValueError(f"Run mode '{run_mode}' does not exist. Please choose one of: [normal, schedule, api]")
        
    except Exception:
        module_path = Path(__file__).resolve().parent
        with open(module_path / "log" / "run_error.log", "a", encoding="utf-8-sig") as f:
            f.write(f"runing 에러 발생\n{u.get_error_info()}\n")


# run.py 내부 main 함수 수정
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_mode", type=str, choices=['normal', 'schedule', 'api'], required=True, help="실행 방식 선택")
    parser.add_argument("--env",      type=str, choices=["dev", "stage", "release"],   required=True, help="실행 환경 설정")
    parser.add_argument("--role",     type=str, choices=['producer', 'consumer'],      required=True, help="컨테이너의 역할")
    parser.add_argument("--engine",   type=str, choices=['k8s', 'docker', 'direct'],   required=True, help="실행 엔진 선택")
    parser.add_argument("--pin")
    args = parser.parse_args()
    running(args)



if __name__ == "__main__":
    main()