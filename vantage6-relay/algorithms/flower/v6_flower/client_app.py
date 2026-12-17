import numpy as np
from flwr.app import ArrayRecord, Context, Message, MetricRecord, RecordDict
from flwr.clientapp import ClientApp

app = ClientApp()

# Every site samples its own points on the same line, so FedAvg should find it.
TRUE_W, TRUE_B = 2.0, 1.0
NUM_POINTS = 100
LOCAL_STEPS = 20
LEARNING_RATE = 0.1


def _data(node_id: int) -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(node_id)
    x = rng.uniform(-1, 1, NUM_POINTS)
    y = TRUE_W * x + TRUE_B + rng.normal(0, 0.1, NUM_POINTS)
    return x, y


def _loss(model: np.ndarray, x: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((model[0] * x + model[1] - y) ** 2))


@app.train()
def train(msg: Message, context: Context) -> Message:
    model = msg.content["arrays"].to_numpy_ndarrays()[0]
    x, y = _data(context.node_id)
    for _ in range(LOCAL_STEPS):
        err = model[0] * x + model[1] - y
        model = model - LEARNING_RATE * 2 * np.array([np.mean(err * x), np.mean(err)])
    content = RecordDict(
        {
            "arrays": ArrayRecord([model]),
            "metrics": MetricRecord(
                {"train_loss": _loss(model, x, y), "num-examples": NUM_POINTS}
            ),
        }
    )
    return Message(content=content, reply_to=msg)


@app.evaluate()
def evaluate(msg: Message, context: Context) -> Message:
    model = msg.content["arrays"].to_numpy_ndarrays()[0]
    x, y = _data(context.node_id)
    metrics = {"eval_loss": _loss(model, x, y), "num-examples": NUM_POINTS}
    return Message(content=RecordDict({"metrics": MetricRecord(metrics)}), reply_to=msg)
