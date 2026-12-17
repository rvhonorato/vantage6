import numpy as np
from flwr.app import ArrayRecord, Context
from flwr.serverapp import Grid, ServerApp
from flwr.serverapp.strategy import FedAvg

app = ServerApp()


@app.main()
def main(grid: Grid, context: Context) -> None:
    cfg = context.run_config
    model = ArrayRecord([np.ones((1, 1))])
    result = FedAvg(min_available_nodes=cfg["min-nodes"]).start(
        grid=grid, initial_arrays=model, num_rounds=cfg["num-server-rounds"]
    )
    np.savez(cfg["model-path"], *result.arrays.to_numpy_ndarrays())
