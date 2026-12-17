import numpy as np
from flwr.app import ArrayRecord, Context
from flwr.serverapp import Grid, ServerApp
from flwr.serverapp.strategy import FedAvg

app = ServerApp()


@app.main()
def main(grid: Grid, context: Context) -> None:
    cfg = context.run_config
    # Linear model [w, b]
    model = ArrayRecord([np.zeros(2)])
    result = FedAvg(min_available_nodes=cfg["min-nodes"]).start(
        grid=grid, initial_arrays=model, num_rounds=cfg["num-server-rounds"]
    )
    w, b = result.arrays.to_numpy_ndarrays()[0]
    np.savez(cfg["model-path"], w=w, b=b)
