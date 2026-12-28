"""Prepare raw and canonical reads from a tutorial server."""

from argparse import ArgumentParser

import acquirium as aq

parser = ArgumentParser(description=__doc__)
parser.add_argument("--address", help="URL of an already-running Acquirium server")
args = parser.parse_args()

if args.address:
    # Attach to the server at this URL.
    plant = aq.init(address=args.address)
else:
    # Keep this session open. It owns the server and its configured driver.
    plant = aq.init("acquirium.toml")

# These names come from the driver config and the driver's declaration.
level = plant.stream("demo-tank", "level")


def show_level():
    """Compare the original samples with the current view of the same stream."""
    epoch = plant.engine_snapshot()["epoch"]
    print("Raw samples")
    print(level.dataframe(view="raw", epoch=epoch, order="desc", limit=12).reverse())

    # Once we install the cleaner, the default read follows its output.
    print("Default view")
    print(level.dataframe(epoch=epoch, order="desc", limit=6).reverse())
