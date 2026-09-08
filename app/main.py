from fastapi import FastAPI

from app.scrapy_core.cashify import router as cashify_router
from app.scrapy_core.cashify import buy_router as cashify_buy_router
from app.scrapy_core.controlz import router as controlz_router
from app.scrapy_core.grest import router as grest_router
from app.scrapy_core.xtracover import buy_router as xtracover_buy_router
from app.scrapy_core.xtracover import router as xtracover_router

app = FastAPI()
app.include_router(cashify_router)
app.include_router(cashify_buy_router)
app.include_router(grest_router)
app.include_router(controlz_router)
app.include_router(xtracover_router)
app.include_router(xtracover_buy_router)

@app.get("/")
def read_root():
    return {"Hello": "World"}


@app.get("/items/{item_id}")
def read_item(item_id: int, q: str | None = None):
    return {"item_id": item_id, "q": q}