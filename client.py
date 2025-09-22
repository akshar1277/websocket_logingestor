#!/usr/bin/env python3
"""
client for testing websocket server
"""

import asyncio
import json
import logging
import random
import time
import websockets

# logging setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# server url
SERVER_URL = "ws://localhost:8765"

async def send_msgs(client_num: int, msg_count: int = 10):
    """send messages from client"""
    try:
        async with websockets.connect(SERVER_URL) as ws:
            log.info(f"client {client_num} connected")
            
            for i in range(msg_count):
                # make test message
                levels = ["info", "warning", "error", "debug"]
                msgs = [
                    "User signed in",
                    "Database query executed", 
                    "File uploaded successfully",
                    "API request processed",
                    "Cache miss occurred",
                    "Session expired",
                    "Payment processed",
                    "Email sent",
                    "Backup completed",
                    "System health check"
                ]
                
                msg = {
                    "level": random.choice(levels),
                    "message": f"Client {client_num}: {random.choice(msgs)} (msg {i+1})"
                }
                
                t_start = time.time()
                
                # send it
                await ws.send(json.dumps(msg))
                
                # get response
                resp = await ws.recv()
                resp_data = json.loads(resp)
                
                lat = (time.time() - t_start) * 1000
                
                if "status" in resp_data:
                    log.info(f"client {client_num} msg {i+1}: {resp_data['status']} "
                              f"(qsize: {resp_data['qsize']}, lat: {lat:.2f}ms)")
                else:
                    log.error(f"client {client_num} msg {i+1}: error - {resp_data}")
                
                # wait a bit
                await asyncio.sleep(0.1)
                
            log.info(f"client {client_num} sent {msg_count} messages")
            
    except Exception as e:
        log.error(f"client {client_num} error: {e}")

async def test_bad_msgs(client_num: int):
    """test sending bad messages"""
    try:
        async with websockets.connect(SERVER_URL) as ws:
            log.info(f"error test client {client_num} connected")
            
            # bad messages to test
            bad_msgs = [
                "not json",  # bad json
                json.dumps({"level": "info"}),  # no message field
                json.dumps({"message": "test"}),  # no level field
                json.dumps({"level": 123, "message": "test"}),  # wrong level type
                json.dumps({"level": "info", "message": 456}),  # wrong message type
            ]
            
            for i, bad_msg in enumerate(bad_msgs):
                await ws.send(bad_msg)
                resp = await ws.recv()
                resp_data = json.loads(resp)
                log.info(f"error test {i+1}: {resp_data}")
                
            log.info(f"error test client {client_num} done")
            
    except Exception as e:
        log.error(f"error test client {client_num} error: {e}")

async def stress_test(clients: int = 10, msgs_per_client: int = 20):
    """stress test with lots of clients"""
    log.info(f"stress test: {clients} clients, {msgs_per_client} msgs each")
    
    # make tasks
    tasks = []
    for i in range(clients):
        task = asyncio.create_task(send_msgs(i, msgs_per_client))
        tasks.append(task)
    
    # add error test
    error_task = asyncio.create_task(test_bad_msgs(999))
    tasks.append(error_task)
    
    t_start = time.time()
    
    # run everything
    await asyncio.gather(*tasks, return_exceptions=True)
    
    t_total = time.time() - t_start
    total_msgs = clients * msgs_per_client
    
    log.info(f"stress test done:")
    log.info(f"  time: {t_total:.2f}s")
    log.info(f"  total msgs: {total_msgs}")
    log.info(f"  msgs/sec: {total_msgs/t_total:.2f}")

async def basic_demo():
    """basic demo"""
    log.info("basic demo starting")
    
    # run some clients
    tasks = [
        asyncio.create_task(send_msgs(1, 5)),
        asyncio.create_task(send_msgs(2, 5)),
        asyncio.create_task(send_msgs(3, 5)),
    ]
    
    await asyncio.gather(*tasks, return_exceptions=True)
    log.info("basic demo done")

async def main():
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "stress":
        # stress test
        clients = int(sys.argv[2]) if len(sys.argv) > 2 else 50
        msgs = int(sys.argv[3]) if len(sys.argv) > 3 else 10
        await stress_test(clients, msgs)
    else:
        # basic demo
        await basic_demo()

if __name__ == "__main__":
    asyncio.run(main())