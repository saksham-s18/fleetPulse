"""A minimal SMTP server for tests: speaks the protocol, delivers nothing.

Replies are scripted per command, so a test can make a real client meet a
refused recipient, a full mailbox, a dropped connection or a silent server.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from email import message_from_bytes, policy
from email.message import EmailMessage


@dataclass
class SmtpServer:
    """``replies`` maps a command (``RCPT``, ``DATA``, ``.``) to its answers.

    Each use consumes one answer; an empty list means success. ``drop`` closes
    the connection when the command arrives, ``hang`` never answers it.
    """

    replies: dict[str, list[str]] = field(default_factory=dict)
    received: list[EmailMessage] = field(default_factory=list)
    recipients: list[str] = field(default_factory=list)
    commands: list[str] = field(default_factory=list)
    port: int = 0
    _server: asyncio.Server | None = None

    async def __aenter__(self) -> SmtpServer:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_: object) -> None:
        assert self._server is not None
        self._server.close()

    def _reply(self, command: str, default: str) -> str:
        scripted = self.replies.get(command)
        return scripted.pop(0) if scripted else default

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        async def say(line: str) -> None:
            writer.write(f"{line}\r\n".encode())
            await writer.drain()

        try:
            await say("220 test")
            while line := await reader.readline():
                command = line.split()[0].decode().upper() if line.split() else ""
                self.commands.append(command)
                default = {"EHLO": "250 test", "DATA": "354 go on", "QUIT": "221 bye"}
                answer = self._reply(command, default.get(command, "250 ok"))
                if answer == "drop":
                    return
                if answer == "hang":
                    await asyncio.sleep(3600)
                if command == "RCPT" and answer.startswith("250"):
                    self.recipients.append(line.decode().split("<")[1].split(">")[0])
                await say(answer)
                if command == "QUIT":
                    return
                if command == "DATA" and answer.startswith("354"):
                    content = await reader.readuntil(b"\r\n.\r\n")
                    final = self._reply(".", "250 queued")
                    if final == "drop":
                        return
                    if final.startswith("250"):
                        self.received.append(
                            message_from_bytes(content[:-3], policy=policy.default)
                        )
                    await say(final)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
