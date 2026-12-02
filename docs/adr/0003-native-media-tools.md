# 0003 Run codecs as bounded worker subprocesses

The image worker invokes libvips through its CLI, and the video worker runs FFprobe and FFmpeg before calling libvips. Subprocess timeouts contain native decode failures per job. The container limits scratch, PID count, memory, and CPU. Inputs use server-generated local paths, and video probing uses an allowlist of local protocols and formats.

This replaces the initial govips binding proposal. It keeps native codecs out of the API and maintenance images and lets both worker images use the same Go entry point. Each worker has its own container image and queue.
