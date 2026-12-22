# Copyright (C) 2018-2026 by xcentaurix
# License: GNU General Public License v3.0


from Components.config import config, ConfigSelection
from . import _
from .Debug import logger  # noqa: F401, pylint: disable=unused-import  # creates config.plugins.streamproxycockpit

# Which video variant of a stream is played, when it offers several. The highest one, or a lower one for a line that is too slow
# for it. Read when a channel is started (LiveProxyUnmuxed.video_quality).
config.plugins.streamproxycockpit.video_quality = ConfigSelection(
    default="highest", choices=[("highest", _("Highest")), ("medium", _("Medium")), ("lowest", _("Lowest"))])
