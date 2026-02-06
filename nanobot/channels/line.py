"""LINE Messaging API channel implementation using line-bot-sdk v3."""

import asyncio
from typing import Any

from loguru import logger

from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config.schema import LineConfig

try:
    from linebot.v3.exceptions import InvalidSignatureError
    from linebot.v3.messaging import (
        AsyncApiClient,
        AsyncMessagingApi,
        Configuration,
        PushMessageRequest,
        TextMessage,
    )
    from linebot.v3.webhook import WebhookHandler
    from linebot.v3.webhooks import (
        MessageEvent,
        TextMessageContent,
    )
    LINE_AVAILABLE = True
except ImportError:
    LINE_AVAILABLE = False


class LineChannel(BaseChannel):
    """
    LINE Messaging API channel using webhook.

    Runs a lightweight HTTP server to receive webhook events from LINE Platform,
    and uses the Messaging API to send messages back.

    Requires:
    - Channel Secret and Channel Access Token from LINE Developers Console
    - Webhook URL configured in LINE Developers Console pointing to this server
    """

    name = "line"

    def __init__(self, config: LineConfig, bus: MessageBus):
        super().__init__(config, bus)
        self.config: LineConfig = config
        self._handler: Any = None
        self._configuration: Any = None
        self._server: Any = None
        self._runner: Any = None

    async def start(self) -> None:
        """Start the LINE webhook server."""
        if not LINE_AVAILABLE:
            logger.error("LINE SDK not installed. Run: pip install line-bot-sdk")
            return

        if not self.config.channel_secret or not self.config.channel_access_token:
            logger.error("LINE channel_secret and channel_access_token not configured")
            return

        self._running = True

        # Configure LINE SDK
        self._configuration = Configuration(
            access_token=self.config.channel_access_token
        )
        self._handler = WebhookHandler(self.config.channel_secret)

        # Capture the running loop for thread-safe coroutine scheduling
        loop = asyncio.get_running_loop()

        # Register message event handler
        @self._handler.add(MessageEvent, message=TextMessageContent)
        def handle_text_message(event: MessageEvent) -> None:
            # Schedule async handling in the event loop
            asyncio.run_coroutine_threadsafe(
                self._on_text_message(event), loop
            )

        # Start webhook HTTP server using aiohttp
        from aiohttp import web

        app = web.Application()
        app.router.add_post("/callback", self._webhook_handler)

        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "0.0.0.0", self.config.port)
        await site.start()

        logger.info(f"LINE webhook server started on port {self.config.port}")
        logger.info("Configure your LINE webhook URL to point to /callback on this server")

        # Keep running until stopped
        while self._running:
            await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop the LINE webhook server."""
        self._running = False
        if self._runner:
            await self._runner.cleanup()
            self._runner = None
        logger.info("LINE channel stopped")

    async def send(self, msg: OutboundMessage) -> None:
        """Send a message through LINE Messaging API using push message."""
        if not self._configuration:
            logger.warning("LINE client not initialized")
            return

        try:
            async with AsyncApiClient(self._configuration) as api_client:
                messaging_api = AsyncMessagingApi(api_client)
                await messaging_api.push_message(
                    PushMessageRequest(
                        to=msg.chat_id,
                        messages=[TextMessage(text=msg.content)],
                    )
                )
                logger.debug(f"LINE message sent to {msg.chat_id}")
        except Exception as e:
            logger.error(f"Error sending LINE message: {e}")

    async def _webhook_handler(self, request: Any) -> Any:
        """Handle incoming webhook requests from LINE Platform."""
        from aiohttp import web

        signature = request.headers.get("X-Line-Signature", "")
        body = await request.text()

        try:
            self._handler.handle(body, signature)
        except InvalidSignatureError:
            logger.warning("Invalid LINE webhook signature")
            return web.Response(status=400, text="Invalid signature")
        except Exception as e:
            logger.error(f"Error handling LINE webhook: {e}")
            return web.Response(status=500, text="Internal server error")

        return web.Response(text="OK")

    async def _on_text_message(self, event: MessageEvent) -> None:
        """Handle incoming text messages from LINE."""
        try:
            source = event.source
            sender_id = getattr(source, "user_id", None) if source else None

            if not sender_id:
                logger.warning("LINE message received without user_id, skipping")
                return

            # Determine chat_id based on source type
            source_type = source.type if source else "user"
            if source_type == "group":
                chat_id = getattr(source, "group_id", sender_id)
            elif source_type == "room":
                chat_id = getattr(source, "room_id", sender_id)
            else:
                chat_id = sender_id

            content = event.message.text if event.message else ""

            if not content:
                return

            logger.debug(f"LINE message from {sender_id}: {content[:50]}...")

            # Forward to the message bus
            await self._handle_message(
                sender_id=str(sender_id),
                chat_id=str(chat_id),
                content=content,
                metadata={
                    "message_id": event.message.id if event.message else "",
                    "source_type": source_type,
                    "reply_token": event.reply_token,
                }
            )
        except Exception as e:
            logger.error(f"Error processing LINE message: {e}")
