from pydantic import BaseModel

class Resource(BaseModel):
  cpu: int
  memory: int