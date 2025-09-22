"""
マルチエージェント ToDo ダッシュボード - メインアプリケーション
FastAPI + SQLite + WebSocket でローカル動作可能なダッシュボード
"""

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, FileResponse
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Boolean, Text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from pydantic import BaseModel
from datetime import datetime, timedelta
from typing import List, Optional
import json
import asyncio
import uvicorn
import os
import socket
import subprocess

# データベース設定
import os
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./todo_dashboard.db")
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# データベースモデル
class TodoItem(Base):
    __tablename__ = "todos"

    id = Column(Integer, primary_key=True, index=True)
    title = Column(String, index=True)
    description = Column(Text)
    category = Column(String, default="General")
    priority = Column(String, default="Medium")  # High, Medium, Low
    status = Column(String, default="Pending")   # Pending, In Progress, Completed
    due_date = Column(DateTime)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime)

# Pydanticモデル
class TodoCreate(BaseModel):
    title: str
    description: Optional[str] = ""
    category: Optional[str] = "General"
    priority: Optional[str] = "Medium"
    due_date: Optional[datetime] = None

class TodoUpdate(BaseModel):
    title: Optional[str] = None
    description: Optional[str] = None
    category: Optional[str] = None
    priority: Optional[str] = None
    status: Optional[str] = None
    due_date: Optional[datetime] = None

class TodoResponse(BaseModel):
    id: int
    title: str
    description: str
    category: str
    priority: str
    status: str
    due_date: Optional[datetime]
    created_at: datetime
    updated_at: datetime
    completed_at: Optional[datetime]

    class Config:
        from_attributes = True

# データベース初期化
Base.metadata.create_all(bind=engine)

# FastAPIアプリケーション初期化
app = FastAPI(title="ToDo Dashboard", description="マルチエージェント ToDo ダッシュボード")

# 静的ファイル配信設定
os.makedirs("static", exist_ok=True)
os.makedirs("templates", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

# WebSocket接続管理
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_text(json.dumps(message))
            except:
                pass

manager = ConnectionManager()

# データベース依存性
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# マルチエージェント実装
class TaskManagerAgent:
    """タスク管理エージェント"""

    def __init__(self, db: Session):
        self.db = db

    async def create_task(self, task_data: TodoCreate) -> TodoResponse:
        """新しいタスクを作成"""
        db_todo = TodoItem(**task_data.dict())
        self.db.add(db_todo)
        self.db.commit()
        self.db.refresh(db_todo)

        # リアルタイム更新通知
        await manager.broadcast({
            "type": "task_created",
            "data": TodoResponse.from_orm(db_todo).dict()
        })

        return TodoResponse.from_orm(db_todo)

    async def update_task(self, task_id: int, task_data: TodoUpdate) -> TodoResponse:
        """タスクを更新"""
        db_todo = self.db.query(TodoItem).filter(TodoItem.id == task_id).first()
        if not db_todo:
            raise HTTPException(status_code=404, detail="Task not found")

        update_data = task_data.dict(exclude_unset=True)
        if "status" in update_data and update_data["status"] == "Completed":
            update_data["completed_at"] = datetime.utcnow()

        for field, value in update_data.items():
            setattr(db_todo, field, value)

        db_todo.updated_at = datetime.utcnow()
        self.db.commit()
        self.db.refresh(db_todo)

        # リアルタイム更新通知
        await manager.broadcast({
            "type": "task_updated",
            "data": TodoResponse.from_orm(db_todo).dict()
        })

        return TodoResponse.from_orm(db_todo)

    def get_tasks(self, category: Optional[str] = None, status: Optional[str] = None) -> List[TodoResponse]:
        """タスク一覧を取得"""
        query = self.db.query(TodoItem)

        if category:
            query = query.filter(TodoItem.category == category)
        if status:
            query = query.filter(TodoItem.status == status)

        tasks = query.order_by(TodoItem.created_at.desc()).all()
        return [TodoResponse.from_orm(task) for task in tasks]

    async def delete_task(self, task_id: int):
        """タスクを削除"""
        db_todo = self.db.query(TodoItem).filter(TodoItem.id == task_id).first()
        if not db_todo:
            raise HTTPException(status_code=404, detail="Task not found")

        self.db.delete(db_todo)
        self.db.commit()

        # リアルタイム更新通知
        await manager.broadcast({
            "type": "task_deleted",
            "data": {"id": task_id}
        })

class AnalyticsAgent:
    """統計分析エージェント"""

    def __init__(self, db: Session):
        self.db = db

    def get_statistics(self) -> dict:
        """統計情報を取得"""
        total_tasks = self.db.query(TodoItem).count()
        completed_tasks = self.db.query(TodoItem).filter(TodoItem.status == "Completed").count()
        pending_tasks = self.db.query(TodoItem).filter(TodoItem.status == "Pending").count()
        in_progress_tasks = self.db.query(TodoItem).filter(TodoItem.status == "In Progress").count()

        # カテゴリ別統計
        categories = self.db.query(TodoItem.category).distinct().all()
        category_stats = {}
        for cat in categories:
            category = cat[0]
            count = self.db.query(TodoItem).filter(TodoItem.category == category).count()
            category_stats[category] = count

        # 優先度別統計
        priority_stats = {
            "High": self.db.query(TodoItem).filter(TodoItem.priority == "High").count(),
            "Medium": self.db.query(TodoItem).filter(TodoItem.priority == "Medium").count(),
            "Low": self.db.query(TodoItem).filter(TodoItem.priority == "Low").count()
        }

        completion_rate = (completed_tasks / total_tasks * 100) if total_tasks > 0 else 0

        return {
            "total_tasks": total_tasks,
            "completed_tasks": completed_tasks,
            "pending_tasks": pending_tasks,
            "in_progress_tasks": in_progress_tasks,
            "completion_rate": round(completion_rate, 1),
            "category_stats": category_stats,
            "priority_stats": priority_stats
        }

    def get_daily_completion_trend(self, days: int = 7) -> dict:
        """日別完了トレンドを取得"""
        from sqlalchemy import func, Date

        end_date = datetime.now().date()
        start_date = end_date - timedelta(days=days-1)

        results = self.db.query(
            func.date(TodoItem.completed_at).label('date'),
            func.count(TodoItem.id).label('count')
        ).filter(
            TodoItem.completed_at >= start_date,
            TodoItem.completed_at <= end_date,
            TodoItem.status == "Completed"
        ).group_by(func.date(TodoItem.completed_at)).all()

        # 全日付を含むデータを作成
        trend_data = []
        for i in range(days):
            date = start_date + timedelta(days=i)
            count = next((r.count for r in results if r.date == date), 0)
            trend_data.append({
                "date": date.isoformat(),
                "completed": count
            })

        return {"trend": trend_data}

class NotificationAgent:
    """通知エージェント"""

    def __init__(self, db: Session):
        self.db = db

    def get_overdue_tasks(self) -> List[TodoResponse]:
        """期限切れタスクを取得"""
        now = datetime.utcnow()
        overdue_tasks = self.db.query(TodoItem).filter(
            TodoItem.due_date < now,
            TodoItem.status.in_(["Pending", "In Progress"])
        ).all()

        return [TodoResponse.from_orm(task) for task in overdue_tasks]

    def get_upcoming_tasks(self, hours: int = 24) -> List[TodoResponse]:
        """期限が近いタスクを取得"""
        now = datetime.utcnow()
        upcoming_deadline = now + timedelta(hours=hours)

        upcoming_tasks = self.db.query(TodoItem).filter(
            TodoItem.due_date.between(now, upcoming_deadline),
            TodoItem.status.in_(["Pending", "In Progress"])
        ).all()

        return [TodoResponse.from_orm(task) for task in upcoming_tasks]

# API エンドポイント
@app.get("/", response_class=HTMLResponse)
async def read_dashboard():
    """ダッシュボードページを表示"""
    with open("templates/dashboard.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.get("/create", response_class=HTMLResponse)
async def read_create_page():
    """タスク作成ページを表示"""
    with open("templates/create.html", "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket接続"""
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            # クライアントからのメッセージ処理
            message = json.loads(data)
            if message.get("type") == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@app.get("/api/tasks", response_model=List[TodoResponse])
async def get_tasks(
    category: Optional[str] = None,
    status: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """タスク一覧取得"""
    agent = TaskManagerAgent(db)
    return agent.get_tasks(category=category, status=status)

@app.post("/api/tasks", response_model=TodoResponse)
async def create_task(task: TodoCreate, db: Session = Depends(get_db)):
    """タスク作成"""
    agent = TaskManagerAgent(db)
    return await agent.create_task(task)

@app.put("/api/tasks/{task_id}", response_model=TodoResponse)
async def update_task(task_id: int, task: TodoUpdate, db: Session = Depends(get_db)):
    """タスク更新"""
    agent = TaskManagerAgent(db)
    return await agent.update_task(task_id, task)

@app.delete("/api/tasks/{task_id}")
async def delete_task(task_id: int, db: Session = Depends(get_db)):
    """タスク削除"""
    agent = TaskManagerAgent(db)
    await agent.delete_task(task_id)
    return {"message": "Task deleted successfully"}

@app.get("/api/statistics")
async def get_statistics(db: Session = Depends(get_db)):
    """統計情報取得"""
    agent = AnalyticsAgent(db)
    return agent.get_statistics()

@app.get("/api/analytics/trend")
async def get_completion_trend(days: int = 7, db: Session = Depends(get_db)):
    """完了トレンド取得"""
    agent = AnalyticsAgent(db)
    return agent.get_daily_completion_trend(days)

@app.get("/api/notifications/overdue")
async def get_overdue_tasks(db: Session = Depends(get_db)):
    """期限切れタスク取得"""
    agent = NotificationAgent(db)
    return agent.get_overdue_tasks()

@app.get("/api/notifications/upcoming")
async def get_upcoming_tasks(hours: int = 24, db: Session = Depends(get_db)):
    """期限が近いタスク取得"""
    agent = NotificationAgent(db)
    return agent.get_upcoming_tasks(hours)

# 定期的な通知チェック
async def notification_scheduler():
    """定期的な通知チェック"""
    while True:
        try:
            db = SessionLocal()
            notification_agent = NotificationAgent(db)

            # 期限切れタスクの通知
            overdue_tasks = notification_agent.get_overdue_tasks()
            if overdue_tasks:
                await manager.broadcast({
                    "type": "overdue_notification",
                    "data": {
                        "count": len(overdue_tasks),
                        "tasks": [task.dict() for task in overdue_tasks[:3]]  # 最大3件
                    }
                })

            # 期限が近いタスクの通知
            upcoming_tasks = notification_agent.get_upcoming_tasks()
            if upcoming_tasks:
                await manager.broadcast({
                    "type": "upcoming_notification",
                    "data": {
                        "count": len(upcoming_tasks),
                        "tasks": [task.dict() for task in upcoming_tasks[:3]]  # 最大3件
                    }
                })

            db.close()
        except Exception as e:
            print(f"Notification error: {e}")

        await asyncio.sleep(300)  # 5分毎にチェック

def get_local_ip():
    """ローカルネットワークのIPアドレスを取得"""
    try:
        # macOSでWi-FiのIPアドレスを取得
        result = subprocess.run(['ifconfig', 'en0'], capture_output=True, text=True)
        lines = result.stdout.split('\n')
        for line in lines:
            if 'inet ' in line and '127.0.0.1' not in line:
                ip = line.split()[1]
                return ip
    except:
        pass

    try:
        # 汎用的な方法でIPアドレスを取得
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except:
        return "localhost"

# アプリケーション起動時の処理
@app.on_event("startup")
async def startup_event():
    """アプリケーション起動時の処理"""
    print("🚀 ToDo Dashboard starting...")

    # 通知スケジューラーを開始
    asyncio.create_task(notification_scheduler())

    # IPアドレスを取得
    local_ip = get_local_ip()

    print("✅ ToDo Dashboard ready!")
    print("="*60)
    print("📍 LOCAL ACCESS:")
    print(f"   http://localhost:8000")
    print(f"   http://127.0.0.1:8000")
    print("")
    print("📱 NETWORK ACCESS (iPad/Phone):")
    print(f"   http://{local_ip}:8000")
    print("="*60)
    print(f"💡 Other devices can access: http://{local_ip}:8000")
    print("⚠️  Make sure devices are on the same Wi-Fi network")

if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        reload=False,  # Render用にreloadを無効
        log_level="info"
    )