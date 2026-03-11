import os
from sqlalchemy import create_engine, Column, Integer, String, Text, DateTime, func
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://nikita:password@localhost:5432/db_for_learn",
)

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class Error(Base):
    __tablename__ = "errors"

    id = Column(Integer, primary_key=True, autoincrement=True)
    time = Column(DateTime(timezone=True), server_default=func.now())
    code = Column(Integer, nullable=False)
    message = Column(Text, nullable=False)
    details = Column(Text, nullable=False)


def init_db():
    """Создаёт таблицу errors, если её нет"""
    Base.metadata.create_all(bind=engine)


def get_session():
    return SessionLocal()
