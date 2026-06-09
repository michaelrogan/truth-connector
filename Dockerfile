# Truth Social presidential-post MCP connector — for public hosting. No API key.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# Free + keyless. Reads the public trumpstruth.org RSS archive of @realDonaldTrump.
# Optional: TRUTHSOCIAL_FEED_URL (override feed), TRUTHSOCIAL_MAX_RPS.
# NOTE: truthsocial.com directly is Cloudflare-protected and will be blocked from
# a cloud host — keep the default trumpstruth.org feed.
# PORT is injected by the host; the server binds to it automatically.
CMD ["python", "server.py"]
