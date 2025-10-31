from typing import Optional
from pydantic import BaseModel
from models.resources import Resource

class Task(BaseModel):
  id: int
  name: str
  image: str
  type: str
  timeout: Optional[int] = None
  env: dict[str, str]
  health: Optional[str] = None
  retries: int = 0
  priority: int = 0
  resources: Optional[Resource] = None