#!/usr/bin/env python3
"""
websocket server for log stuff
"""

import asyncio
import json
import logging
import signal
import sqlite3
import time
from typing import Dict, Any, Optional
import websockets
import aiosqlite

# logging setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# global vars
msg_queue = None
db_file = "logs.db"
workers = []
stop_flag = None
clients = set()

async def setup_db():
    """setup the database"""
    async with aiosqlite.connect(db_file) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                level TEXT NOT NULL,
                message TEXT NOT NULL,
                timestamp REAL NOT NULL
            )
        """)
        await db.commit()

def check_msg(msg_data: Dict[str, Any]) -> Optional[str]:
    """check if message is valid"""
    if not isinstance(msg_data, dict):
        return "not a json object"
        
    if "level" not in msg_data:
        return "level field missing"
        
    if "message" not in msg_data:
        return "message field missing"
        
    if not isinstance(msg_data["level"], str):
        return "level should be string"
        
    if not isinstance(msg_data["message"], str):
        return "message should be string"
        
    return None

async def handle_ws_client(ws, path):
    """handle client connection"""
    addr = ws.remote_address
    clients.add(ws)
    log.info(f"new client: {addr}")
    
    try:
        async for raw_msg in ws:
            t1 = time.time()
            
            try:
                # parse json
                try:
                    msg = json.loads(raw_msg)
                except json.JSONDecodeError as e:
                    err = {"error": f"bad json: {str(e)}"}
                    await ws.send(json.dumps(err))
                    continue
                
                # check if valid
                check_result = check_msg(msg)
                if check_result:
                    err = {"error": check_result}
                    await ws.send(json.dumps(err))
                    continue
                
                # add time
                msg["timestamp"] = time.time()
                
                # put in queue
                try:
                    msg_queue.put_nowait(msg)
                    
                    # send ack
                    ack = {
                        "status": "enqueued",
                        "qsize": msg_queue.qsize()
                    }
                    await ws.send(json.dumps(ack))
                    
                    # check timing
                    lat = (time.time() - t1) * 1000
                    if lat > 100:
                        log.warning(f"slow response: {lat:.2f}ms")
                        
                except asyncio.QueueFull:
                    err = {"error": "queue is full"}
                    await ws.send(json.dumps(err))
                    
            except Exception as e:
                log.error(f"msg error from {addr}: {e}")
                err = {"error": "server error"}
                await ws.send(json.dumps(err))
                
    except websockets.exceptions.ConnectionClosed:
        log.info(f"client gone: {addr}")
    except Exception as e:
        log.error(f"client error {addr}: {e}")
    finally:
        clients.discard(ws)

async def db_worker(worker_num: int):
    """process messages and save to db"""
    log.info(f"db worker {worker_num} started")
    
    while not stop_flag.is_set() or not msg_queue.empty():
        try:
            # get msg with timeout
            msg = await asyncio.wait_for(msg_queue.get(), timeout=1.0)
            
            # save to db
            async with aiosqlite.connect(db_file) as db:
                await db.execute(
                    "INSERT INTO logs (level, message, timestamp) VALUES (?, ?, ?)",
                    (msg["level"], msg["message"], msg["timestamp"])
                )
                await db.commit()
            
            # done with this msg
            msg_queue.task_done()
            
        except asyncio.TimeoutError:
            # timeout ok
            continue
        except Exception as e:
            log.error(f"db worker {worker_num} error: {e}")
            
    log.info(f"db worker {worker_num} done")

async def start_db_workers(num_workers: int = 2):
    """start db workers"""
    for i in range(num_workers):
        task = asyncio.create_task(db_worker(i))
        workers.append(task)

async def shutdown(wait_time: int = 10):
    """stop the server"""
    log.info("shutting down...")
    
    # tell workers to stop
    stop_flag.set()
    
    # close clients
    if clients:
        log.info(f"closing {len(clients)} clients")
        await asyncio.gather(
            *[c.close() for c in clients],
            return_exceptions=True
        )
    
    # wait for queue
    if not msg_queue.empty():
        log.info(f"draining queue ({msg_queue.qsize()} msgs left)")
        try:
            await asyncio.wait_for(msg_queue.join(), timeout=wait_time)
            log.info("queue empty")
        except asyncio.TimeoutError:
            log.warning(f"queue timeout after {wait_time}s")
    
    # stop workers
    if workers:
        log.info("stopping workers")
        await asyncio.gather(*workers, return_exceptions=True)
        
    log.info("shutdown done")

async def main():
    global msg_queue, stop_flag
    
    # config
    host = "localhost"
    port = 8765
    q_size = 1000
    
    # setup globals
    msg_queue = asyncio.Queue(maxsize=q_size)
    stop_flag = asyncio.Event()
    
    # setup db
    await setup_db()
    
    # start workers
    await start_db_workers(num_workers=2)
    
    # signal stuff
    def handle_signal():
        log.info("got shutdown signal")
        asyncio.create_task(shutdown())
    
    if hasattr(signal, 'SIGTERM'):
        signal.signal(signal.SIGTERM, lambda s, f: handle_signal())
    if hasattr(signal, 'SIGINT'):
        signal.signal(signal.SIGINT, lambda s, f: handle_signal())
    
    # run server
    log.info(f"starting server on {host}:{port}")
    
    try:
        async with websockets.serve(handle_ws_client, host, port):
            log.info("server running")
            await stop_flag.wait()
    except Exception as e:
        log.error(f"server error: {e}")
    finally:
        log.info("server stopped")

if __name__ == "__main__":
    asyncio.run(main())