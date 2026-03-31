import sys
import os 
import argparse
import warnings
warnings.filterwarnings('ignore')

from utilskit import utils as u

from module import container


def running(args):
    try:
        run_mode = args.run_mode
        env = args.env
        role = args.role # 추가
        # local = args.local
        engine_ = args.engine
        testing_pin = args.pin
        
        # 컨테이너 생성
        Container = container.Container(
            engine_=engine_,
            run_mode=run_mode,
            env=env,
            role=role, # 추가
            # local=local
        )

        # 스케줄러 방식 실행
        if run_mode == 'schedule':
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
            
            # host = config.get('Run', 'api_host')
            # port = config.getint('Run', 'api_port')
            uvicorn.run("run_api:app", host=host, port=port, reload=False)
        # 일반 실행
        elif run_mode == 'normal':
            cont_status, cont_error_info, cont_error_msg = Container.run(testing_pin)
            if cont_status == 2:
                print(cont_error_info)
                print(cont_error_msg)
                sys.exit()
        else:
            print(f"Run mode '{run_mode}' does not exist. Please choose one of: schedule, api, or normal")
            raise ValueError('실행 모드 설정 에러')
    except Exception:
        print("running 계층 에러 발생")
        print(u.get_error_info())

   
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_mode", type=str, choices=['normal', 'schedule', 'api'], required=True, help="실행 방식 선택")
    parser.add_argument("--env",      type=str, choices=["dev", "stage", "release"],   required=True, help="실행 환경 설정")
    parser.add_argument("--role",     type=str, choices=['producer', 'consumer'],      required=True, help="컨테이너의 역할")
    parser.add_argument("--engine",   type=str, choices=['k8s', 'docker', 'direct'],   required=True, help="실행 엔진 선택")
    parser.add_argument("--pin")
    # parser.add_argument('--local', action="store_true")
    args = parser.parse_args()
    running(args)



if __name__ == "__main__":
    main()