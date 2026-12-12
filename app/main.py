# import socket  # noqa: F401
import asyncio
import time
from collections import deque

# KEY-VALUE STORE
store = {}

# SERVER EXCEPTIONS
class ClientDisconnected(Exception):
    pass


class ProtocolError(Exception):
    pass

# SERVER COMMANDS
def ping(args: list[bytes]):
    if len(args) != 0:
        return b"-ERR PING: expected no argument\r\n"
    
    return b"+PONG\r\n"

def echo (args: list[bytes]):
    if len(args) != 1:
        return b"-ERR ECHO: expected 1 argument\r\n"
    message = args[0]
    return b"$" + str(len(message)).encode("ascii") + b"\r\n" + message + b"\r\n"

def set(args: list[bytes]):
    if len(args) < 2:
        return b"-ERR SET: expected at least 2 arguments\r\n"
    k, v = args.popleft(), args.popleft()

    expires_at = None

    while args:
        opt = args.popleft()
        if opt == b'PX':
            if not args:
                return b"-ERR SET: missing value for PX"
            expires_at = args.popleft()
            if not expires_at.isdigit():
                return b"-ERR SET: expected number for PX"
            expires_at = time.monotonic() + int(expires_at)/1000
        else:
            return b"-ERR SET: unexpected argument " + opt 

    store[k] = { 
        "value": v,
        "expires_at": expires_at  
    }
    return b"+OK\r\n"

def get(args: list[bytes]):
    if len(args) != 1:
        return b"-ERR GET: expected 1 argument\r\n"
    key = args[0]
    value = store.get(key)

    if not value:
        return b"$-1\r\n"
    if value["expires_at"] is not None and value["expires_at"] <= time.monotonic():
        store.pop(key)
        return b"$-1\r\n"

    return b"$" + f"{len(value["value"])}".encode() + b"\r\n" + value["value"] + b"\r\n"
    


# SERVER COMMANDS DICT
available_commands = {
    "PING": ping,
    "ECHO": echo,
    "SET": set,
    "GET": get,
}


async def parse(reader: asyncio.StreamReader):
    try:
        prefix = (await reader.readexactly(1))
    except asyncio.IncompleteReadError as e:
        if len(e.partial) == 0: # client closed connection
            raise ClientDisconnected()
        else:   # partial read
            raise ProtocolError("Unexpected EOF")
        
    prefix = prefix.decode('ascii')

    if prefix == "*":  # array
        print("parsing RESP array...")
        # Extract the number of elements.
        array_length = (await reader.readuntil(b"\r\n"))[:-2].decode('utf-8')
        if not array_length.isdigit():
            raise ProtocolError("Did not see size in array header")
        # Parse each element in the array
        message = deque([])
        for i in range(int(array_length)):
            message.append(await parse(reader))

        return message
     
    if prefix == "$":  # bulk string
        print("parsing RESP bulk string")
        #   Extract the byte length.
        string_length = (await reader.readuntil(b"\r\n"))[:-2]
        if not string_length.isdigit():
            raise ProtocolError("Did not see size in bulk string header.")
        
        #   Read exactly that many bytes.
        string = await reader.readexactly(int(string_length))
        print("reading bulk string: " + repr(string))

        #   Consume the trailing 2-byte CRLF.
        crlf = await(reader.readexactly(2))
        if crlf.decode('utf-8') != "\r\n":
            raise ProtocolError("Did not see expected CRLF.")
        
        return string

    else:
        raise ProtocolError("Invalid RESP2 prefix.")

async def handle_client(reader, writer):
    try:
        while True:
            print("listening for message....")
            message = (await parse(reader))

            command = message.popleft().decode('utf-8').upper()
            args = message
            print("Command: " + repr(command))
            print("Arguments: " + repr(args))

            if command in available_commands:
                reply = available_commands[command](args)
                print("Replying: " + reply.decode('utf-8'))
                writer.write(reply)
            else:
                writer.write(b"-ERR Unidentified command\r\n")
            
            await writer.drain()
    except ClientDisconnected:
        print("Client disconnected.")

    except ProtocolError as e:
        print(f"Protocol error: {e}")
        print("Closing connection.")

    finally:
        writer.close()
        await writer.wait_closed()

async def main():
    server = await asyncio.start_server(
        handle_client, "localhost", 6379
    )

    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    asyncio.run(main())
