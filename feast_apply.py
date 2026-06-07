import subprocess

from feast import FeatureStore


REPO_PATH = "./feast_repo"

store = FeatureStore(repo_path=REPO_PATH)

print("--- Run feast apply ---")
subprocess.run(["feast", "apply"], cwd=REPO_PATH, check=True)
