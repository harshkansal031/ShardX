from pydantic import BaseModel, Field


class CreateIndexBody(BaseModel):
    name: str
    shards: int = Field(3, ge=1, le=16)
    replicas: bool = True


class DocumentBody(BaseModel):
    text: str
    metadata: dict = {}


class DocumentWithId(DocumentBody):
    id: str


class DocumentsBody(BaseModel):
    documents: list[DocumentWithId] = Field(max_length=10000)


class SearchBody(BaseModel):
    query: str
    k: int = Field(10, ge=1, le=1000)
    allow_partial: bool = True
