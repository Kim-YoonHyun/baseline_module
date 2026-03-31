from dataclasses import dataclass

@dataclass
class PathParams:
    module_path:str
    src_path:str
    system_path:str

@dataclass
class InfluxParams:
    host:str
    port:int
    token:str
    org:str
    bucket:str 

@dataclass
class MariaParams:
    host:str
    port:int
    user:str
    password:str
    db_name:str

@dataclass
class RunParams:
    test:bool
    push_example:bool
    random_rfid:bool
    danger2safe:bool
    scaling:bool
    scale_score:int
    checkcode_score_table:str

@dataclass
class CommonParams:
    bus_id:str 
    date:str
    now:str
    api_token:str

@dataclass
class Params:
    path:PathParams
    influx:InfluxParams
    maria:MariaParams
    run:RunParams
    common:CommonParams