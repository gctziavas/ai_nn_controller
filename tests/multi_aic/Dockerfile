# One image for every container of the multi-container east-west test: the
# framework, the register and the node broker, and the test's AIC script.
# Build context: the repository's root.
FROM python:3.10-slim

RUN pip install --no-cache-dir redis

COPY controller_components/ai_nn_controller/ /src/ai_nn_controller/
RUN pip install --no-cache-dir /src/ai_nn_controller

COPY controller_components/register/ /register/
COPY controller_components/node_msg_broker/ /node_msg_broker/
COPY tests/multi_aic/aic.py tests/multi_aic/aic_app.conf /aic/

ENV PYTHONUNBUFFERED=1
WORKDIR /aic
CMD ["python3", "aic.py"]
