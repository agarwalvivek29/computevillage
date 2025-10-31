from docker import DockerClient
from models.task import Task

client = DockerClient(base_url="unix://var/run/docker.sock")
network = None

def pull_image(image: str):
  print(f"Pulling image: {image}")
  try:
    res = client.images.pull(image)
    print(f"Image pull completed: {image}")
    return res
  except Exception as e:
    print(f"Error pulling image: {e}")
    raise e

def run_container(task: Task):
  try:
    print(f"Launching container: {task.image}")
    container = client.containers.run(
      image=task.image,
      environment=task.env,
      # healthcheck=task.health,
      restart_policy={"Name": "on-failure", "MaximumRetryCount": task.retries},
      detach=True,
      name=f"task-{task.id}-{task.name}",
      network=network
    )
    print(f"Container launched: {container}")
    return container
  except Exception as e:
    print(f"Error launching container: {e}")
    raise e

def cleanup():
  try:
    print("Cleaning up containers...")
    containers = client.containers.list(all=True)
    for container in containers:
      if container.name.startswith("task-"):
        print(f"Stopping container: {container.name}")
        container.stop()
        print(f"Container stopped: {container.name}")
        container.remove()
        print(f"Container removed: {container.name}")
      else:
        print(f"Skipping container: {container.name}")

    print("Cleaning up networks...")
    networks = client.networks.list()
    for n in networks:
      if n.name == "volunteer-network":
        n.remove()
        print(f"Network removed: {n.name}")
        break
  except Exception as e:
    print(f"Error cleaning up containers: {e}")
    raise e
  print("Containers cleaned up")

def create_network():
  try:
    print("Creating network...")
    network = client.networks.create(name="volunteer-network")
    print(f"Network created: {network}")
    return network
  except Exception as e:
    print(f"Error creating network: {e}")
    raise e