"""The agent of the fidem dashboard: it connects a running `Fidem` to the dashboard and describes its code.

`agent` holds the agent, `manifest` builds the description of the code, `protocol` declares the messages between
the agent and the server. Only `agent` needs `websockets`, so the server imports `protocol` without it.
"""
