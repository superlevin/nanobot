"""Tests for LINE channel configuration and basic setup."""

from unittest.mock import AsyncMock, MagicMock, patch

from nanobot.config.schema import ChannelsConfig, Config, LineConfig


def test_line_config_defaults():
    """Test LineConfig has correct defaults."""
    config = LineConfig()
    assert config.enabled is False
    assert config.channel_secret == ""
    assert config.channel_access_token == ""
    assert config.port == 8443
    assert config.allow_from == []


def test_line_config_custom_values():
    """Test LineConfig with custom values."""
    config = LineConfig(
        enabled=True,
        channel_secret="test_secret",
        channel_access_token="test_token",
        port=9000,
        allow_from=["U1234567890abcdef"],
    )
    assert config.enabled is True
    assert config.channel_secret == "test_secret"
    assert config.channel_access_token == "test_token"
    assert config.port == 9000
    assert config.allow_from == ["U1234567890abcdef"]


def test_channels_config_includes_line():
    """Test that ChannelsConfig includes LINE channel."""
    config = ChannelsConfig()
    assert hasattr(config, "line")
    assert isinstance(config.line, LineConfig)


def test_root_config_includes_line():
    """Test that root Config includes LINE in channels."""
    config = Config()
    assert hasattr(config.channels, "line")
    assert isinstance(config.channels.line, LineConfig)


def test_line_channel_init():
    """Test LineChannel initialization."""
    from nanobot.bus.queue import MessageBus
    from nanobot.channels.line import LineChannel

    config = LineConfig(
        enabled=True,
        channel_secret="secret",
        channel_access_token="token",
    )
    bus = MessageBus()
    channel = LineChannel(config, bus)

    assert channel.name == "line"
    assert channel.config == config
    assert channel._running is False


def test_line_channel_is_allowed():
    """Test LineChannel access control."""
    from nanobot.bus.queue import MessageBus
    from nanobot.channels.line import LineChannel

    config = LineConfig(
        enabled=True,
        channel_secret="secret",
        channel_access_token="token",
        allow_from=["U1234567890abcdef"],
    )
    bus = MessageBus()
    channel = LineChannel(config, bus)

    assert channel.is_allowed("U1234567890abcdef") is True
    assert channel.is_allowed("U0000000000000000") is False


def test_line_channel_is_allowed_empty_list():
    """Test LineChannel allows everyone when allow_from is empty."""
    from nanobot.bus.queue import MessageBus
    from nanobot.channels.line import LineChannel

    config = LineConfig(
        enabled=True,
        channel_secret="secret",
        channel_access_token="token",
    )
    bus = MessageBus()
    channel = LineChannel(config, bus)

    assert channel.is_allowed("any_user_id") is True


async def test_line_channel_start_without_credentials():
    """Test LineChannel start fails gracefully without credentials."""
    from nanobot.bus.queue import MessageBus
    from nanobot.channels.line import LineChannel

    config = LineConfig(enabled=True)
    bus = MessageBus()
    channel = LineChannel(config, bus)

    # Should return without error when credentials are missing
    await channel.start()
    assert channel._running is False


async def test_line_channel_send_without_init():
    """Test LineChannel send logs warning when not initialized."""
    from nanobot.bus.queue import MessageBus
    from nanobot.channels.line import LineChannel
    from nanobot.bus.events import OutboundMessage

    config = LineConfig(enabled=True)
    bus = MessageBus()
    channel = LineChannel(config, bus)

    msg = OutboundMessage(channel="line", chat_id="U1234", content="Hello")
    # Should not raise, just log warning
    await channel.send(msg)
