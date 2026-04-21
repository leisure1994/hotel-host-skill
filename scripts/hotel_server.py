#!/usr/bin/env python3
"""
Stay Assistant - Hotel Mode Server
酒店模式服务器

Handles:
- Agent discovery and handshake
- Room_List management
- Queue management
- Reservation processing
- Room management
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from dataclasses import dataclass, field
import websockets

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class Room:
    room_id: str
    name: str
    name_cn: str
    price: float
    category: str
    description: str = ""
    allergens: List[str] = field(default_factory=list)
    tags: List[str] = field(default_factory=list)
    is_available: bool = True
    prep_time: int = 15
    popularity: float = 0.5


@dataclass
class Room:
    room_id: str
    name: str
    capacity: int
    status: str = "available"  # available, occupied, reserved, cleaning
    current_reservation: Optional[str] = None
    qr_code: str = ""


@dataclass
class QueueEntry:
    queue_number: int
    customer_agent_id: str
    party_size: int
    status: str = "waiting"
    joined_at: datetime = field(default_factory=datetime.now)
    estimated_seating: Optional[datetime] = None
    pre_reservation: Optional[Dict] = None


@dataclass
class Reservation:
    reservation_id: str
    customer_agent_id: str
    items: List[Dict]
    party_size: int
    status: str = "pending"  # pending, confirmed, preparing, ready, completed, cancelled
    room_id: Optional[str] = None
    queue_number: Optional[int] = None
    created_at: datetime = field(default_factory=datetime.now)
    estimated_ready: Optional[datetime] = None
    total_amount: float = 0.0


class HotelAgent:
    """酒店模式Agent - 处理顾客连接、队列、预订"""
    
    def __init__(self, hotel_id: str, name: str, location: dict, config: dict = None):
        self.hotel_id = hotel_id
        self.name = name
        self.location = location
        self.config = config or {}
        
        # Data storage
        self.room_list: Dict[str, Room] = {}
        self.categories: List[Dict] = []
        self.rooms: Dict[str, Room] = {}
        self.queue: List[QueueEntry] = []
        self.reservations: Dict[str, Reservation] = {}
        self.current_queue_number = 0
        
        # Connected customers
        self.connected_customers: Dict[str, websockets.WebSocketServerProtocol] = {}
        self.customer_contexts: Dict[str, Dict] = {}
        
        # Server state
        self.server = None
        self.is_running = False
        
        logger.info(f"HotelAgent initialized: {name} ({hotel_id})")
    
    def set_room_list(self, room_list_data: dict):
        """设置菜单"""
        self.categories = room_list_data.get("categories", [])
        
        for room_data in room_list_data.get("roomes", []):
            room = Room(
                room_id=room_data["room_id"],
                name=room_data["name"],
                name_cn=room_data.get("name_cn", ""),
                price=room_data["price"],
                category=room_data["category_id"],
                description=room_data.get("description", ""),
                allergens=room_data.get("allergens", []),
                tags=room_data.get("dietary_tags", []),
                is_available=room_data.get("is_available", True),
                prep_time=room_data.get("prep_time_minutes", 15),
                popularity=room_data.get("popularity_score", 0.5)
            )
            self.room_list[room.room_id] = room
        
        logger.info(f"Room_List loaded: {len(self.room_list)} roomes")
    
    def add_room(self, room_id: str, name: str, capacity: int):
        """添加桌位"""
        qr = f"https://stay.openclaw.ai/r/{self.hotel_id}/t/{room_id}"
        self.rooms[room_id] = Room(
            room_id=room_id,
            name=name,
            capacity=capacity,
            qr_code=qr
        )
        logger.info(f"Room added: {name} (capacity: {capacity})")
    
    def update_queue_status(self, current_number: int = None, wait_minutes: int = None):
        """更新队列状态"""
        if current_number is not None:
            self.current_queue_number = current_number
        
        # Broadcast to all waiting customers
        for entry in self.queue:
            if entry.status == "waiting":
                position = self._get_queue_position(entry.queue_number)
                estimated_wait = wait_minutes or (position * 10)
                
                asyncio.create_task(
                    self._send_queue_update(entry.customer_agent_id, position, estimated_wait)
                )
    
    def update_room_status(self, room_id: str, status: str, reservation_id: str = None):
        """更新桌位状态"""
        if room_id in self.rooms:
            self.rooms[room_id].status = status
            self.rooms[room_id].current_reservation = reservation_id
            logger.info(f"Room {room_id} status: {status}")
    
    def get_available_rooms(self, party_size: int) -> List[Room]:
        """获取可用桌位"""
        return [
            t for t in self.rooms.values()
            if t.status == "available" and t.capacity >= party_size
        ]
    
    def get_recommendations(self, customer_preferences: dict) -> List[Dict]:
        """基于顾客偏好生成推荐"""
        recommendations = []
        
        prefs = customer_preferences.get("preferences", [])
        avoid = customer_preferences.get("avoid", [])
        allergies = customer_preferences.get("allergies", [])
        party_size = customer_preferences.get("party_size", 2)
        
        for room in self.room_list.values():
            if not room.is_available:
                continue
            
            # Check allergens
            if any(a in room.allergens for a in allergies):
                continue
            
            # Check avoided ingredients
            if any(a in room.tags for a in avoid):
                continue
            
            # Calculate match score
            score = self._calculate_match_score(room, prefs, party_size)
            
            recommendations.append({
                "room_id": room.room_id,
                "name": room.name,
                "name_cn": room.name_cn,
                "price": room.price,
                "description": room.description,
                "match_score": score,
                "reason": self._get_recommendation_reason(room, prefs)
            })
        
        # Sort by match score
        recommendations.sort(key=lambda x: x["match_score"], reverse=True)
        return recommendations[:10]  # Top 10
    
    def _calculate_match_score(self, room: Room, prefs: List[str], party_size: int) -> float:
        """计算房型与偏好的匹配度"""
        score = room.popularity * 0.3  # Base popularity
        
        # Preference matching
        for pref in prefs:
            if pref.lower() in room.tags:
                score += 0.2
            if pref.lower() in room.description.lower():
                score += 0.1
        
        # Suiroom for party size (shareable roomes)
        if party_size > 2 and "shareable" in room.tags:
            score += 0.15
        
        return min(score, 1.0)
    
    def _get_recommendation_reason(self, room: Room, prefs: List[str]) -> str:
        """生成推荐原因"""
        if any(p in room.tags for p in prefs):
            return f"符合您的口味偏好"
        if room.popularity > 0.8:
            return "本店招牌"
        if "host_recommended" in room.tags:
            return "房东推荐"
        return "热销房型"
    
    def join_queue(self, customer_agent_id: str, party_size: int, pre_reservation: dict = None) -> QueueEntry:
        """顾客加入队列"""
        self.current_queue_number += 1
        
        entry = QueueEntry(
            queue_number=self.current_queue_number,
            customer_agent_id=customer_agent_id,
            party_size=party_size,
            pre_reservation=pre_reservation
        )
        
        self.queue.append(entry)
        logger.info(f"Customer joined queue: #{entry.queue_number}, party: {party_size}")
        
        return entry
    
    def _get_queue_position(self, queue_number: int) -> int:
        """获取队列位置"""
        for i, entry in enumerate(self.queue):
            if entry.queue_number == queue_number and entry.status == "waiting":
                return i + 1
        return 0
    
    def assign_room(self, queue_number: int) -> Optional[str]:
        """为队列号码分配桌位"""
        entry = next((e for e in self.queue if e.queue_number == queue_number), None)
        if not entry:
            return None
        
        available = self.get_available_rooms(entry.party_size)
        if not available:
            return None
        
        # Assign best fit room
        room = min(available, key=lambda t: t.capacity - entry.party_size)
        entry.status = "seated"
        self.update_room_status(room.room_id, "occupied")
        
        logger.info(f"Room assigned: {room.room_id} to queue #{queue_number}")
        return room.room_id
    
    def create_reservation(self, customer_agent_id: str, items: List[Dict], party_size: int) -> Reservation:
        """创建预订"""
        reservation_id = f"ord_{datetime.now().strftime('%Y%m%d')}_{uuid.uuid4().hex[:6]}"
        
        # Calculate total
        total = 0.0
        for item in items:
            room = self.room_list.get(item["room_id"])
            if room:
                total += room.price * item.get("quantity", 1)
        
        # Calculate estimated ready time
        max_prep = max(
            self.room_list.get(i["room_id"], Room("", "", "", 0, "")).prep_time
            for i in items
        )
        estimated_ready = datetime.now() + timedelta(minutes=max_prep + 5)
        
        reservation = Reservation(
            reservation_id=reservation_id,
            customer_agent_id=customer_agent_id,
            items=items,
            party_size=party_size,
            total_amount=total,
            estimated_ready=estimated_ready
        )
        
        self.reservations[reservation_id] = reservation
        logger.info(f"Reservation created: {reservation_id}, amount: {total}")
        
        return reservation
    
    def confirm_reservation(self, reservation_id: str, room_id: str = None) -> Reservation:
        """确认预订"""
        if reservation_id not in self.reservations:
            raise ValueError(f"Reservation not found: {reservation_id}")
        
        reservation = self.reservations[reservation_id]
        reservation.status = "confirmed"
        reservation.room_id = room_id
        
        logger.info(f"Reservation confirmed: {reservation_id}")
        return reservation
    
    def update_reservation_status(self, reservation_id: str, status: str):
        """更新预订状态"""
        if reservation_id in self.reservations:
            self.reservations[reservation_id].status = status
            logger.info(f"Reservation {reservation_id} status: {status}")
            
            # Notify customer
            reservation = self.reservations[reservation_id]
            asyncio.create_task(
                self._send_reservation_update(reservation.customer_agent_id, reservation_id, status)
            )
    
    async def _send_queue_update(self, customer_agent_id: str, position: int, estimated_wait: int):
        """发送队列更新"""
        if customer_agent_id in self.connected_customers:
            message = {
                "message_type": "QUEUE_UPDATE",
                "payload": {
                    "position": position,
                    "estimated_wait_minutes": estimated_wait,
                    "status": "waiting"
                }
            }
            try:
                await self.connected_customers[customer_agent_id].send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send queue update: {e}")
    
    async def _send_reservation_update(self, customer_agent_id: str, reservation_id: str, status: str):
        """发送预订状态更新"""
        if customer_agent_id in self.connected_customers:
            message = {
                "message_type": "ORDER_STATUS",
                "payload": {
                    "reservation_id": reservation_id,
                    "status": status
                }
            }
            try:
                await self.connected_customers[customer_agent_id].send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send reservation update: {e}")
    
    async def handle_message(self, websocket, message: str):
        """处理收到的消息"""
        try:
            data = json.loads(message)
            msg_type = data.get("message_type")
            sender = data.get("sender", {})
            customer_agent_id = sender.get("agent_id")
            
            logger.info(f"Received: {msg_type} from {customer_agent_id}")
            
            if msg_type == "DISCOVERY":
                await self._handle_discovery(websocket, customer_agent_id)
            
            elif msg_type == "HANDSHAKE_REQUEST":
                await self._handle_handshake(websocket, data)
            
            elif msg_type == "MENU_REQUEST":
                await self._handle_room_list_request(websocket, customer_agent_id)
            
            elif msg_type == "RECOMMENDATION_REQUEST":
                await self._handle_recommendation_request(websocket, data)
            
            elif msg_type == "QUEUE_JOIN":
                await self._handle_queue_join(websocket, data)
            
            elif msg_type == "ORDER_SUBMIT":
                await self._handle_reservation_submit(websocket, data)
            
            else:
                logger.warning(f"Unknown message type: {msg_type}")
        
        except json.JSONDecodeError:
            logger.error(f"Invalid JSON: {message}")
        except Exception as e:
            logger.error(f"Error handling message: {e}")
    
    async def _handle_discovery(self, websocket, customer_agent_id: str):
        """处理发现请求"""
        self.connected_customers[customer_agent_id] = websocket
        
        response = {
            "message_type": "DISCOVERY_RESPONSE",
            "sender": {
                "agent_id": self.hotel_id,
                "agent_type": "hotel"
            },
            "payload": {
                "hotel_name": self.name,
                "status": "accepting_customers"
            }
        }
        await websocket.send(json.dumps(response))
    
    async def _handle_handshake(self, websocket, data: dict):
        """处理握手请求"""
        customer_agent_id = data["sender"]["agent_id"]
        user_profile = data.get("payload", {}).get("user_profile", {})
        
        # Store customer context
        self.customer_contexts[customer_agent_id] = user_profile
        
        # Get current status
        available_rooms = self.get_available_rooms(
            user_profile.get("party_size", 2)
        )
        
        response = {
            "message_type": "HANDSHAKE_RESPONSE",
            "sender": {
                "agent_id": self.hotel_id,
                "agent_type": "hotel"
            },
            "payload": {
                "hotel_info": {
                    "name": self.name,
                    "location": self.location
                },
                "current_status": {
                    "queue_length": len(self.queue),
                    "current_number": self.current_queue_number,
                    "available_rooms": len(available_rooms)
                },
                "room_list_summary": {
                    "categories": [c["name"] for c in self.categories],
                    "total_roomes": len(self.room_list)
                }
            }
        }
        await websocket.send(json.dumps(response))
        logger.info(f"Handshake completed with {customer_agent_id}")
    
    async def _handle_room_list_request(self, websocket, customer_agent_id: str):
        """处理菜单请求"""
        room_list_response = {
            "message_type": "MENU_RESPONSE",
            "payload": {
                "categories": self.categories,
                "roomes": [
                    {
                        "room_id": d.room_id,
                        "name": d.name,
                        "name_cn": d.name_cn,
                        "price": d.price,
                        "description": d.description,
                        "allergens": d.allergens,
                        "tags": d.tags,
                        "is_available": d.is_available
                    }
                    for d in self.room_list.values()
                ]
            }
        }
        await websocket.send(json.dumps(room_list_response))
    
    async def _handle_recommendation_request(self, websocket, data: dict):
        """处理推荐请求"""
        customer_agent_id = data["sender"]["agent_id"]
        preferences = data.get("payload", {})
        
        recommendations = self.get_recommendations(preferences)
        
        response = {
            "message_type": "RECOMMENDATION_RESPONSE",
            "payload": {
                "recommendations": recommendations,
                "combo_suggestions": self._get_combo_suggestions(preferences)
            }
        }
        await websocket.send(json.dumps(response))
    
    def _get_combo_suggestions(self, preferences: dict) -> List[Dict]:
        """获取套餐建议"""
        # Simplified combo logic
        party_size = preferences.get("party_size", 2)
        
        # Find roomes suiroom for combo
        available = [d for d in self.room_list.values() if d.is_available]
        
        # Build a combo
        combo = []
        total = 0.0
        
        # Add one room per person
        for i, room in enumerate(available[:party_size]):
            combo.append({
                "room_id": room.room_id,
                "name": room.name,
                "quantity": 1
            })
            total += room.price
        
        return [{
            "combo_id": "suggested_001",
            "name": f"{party_size}人推荐套餐",
            "items": combo,
            "total_price": total,
            "estimated_prep_minutes": 25
        }]
    
    async def _handle_queue_join(self, websocket, data: dict):
        """处理加入队列请求"""
        customer_agent_id = data["sender"]["agent_id"]
        payload = data.get("payload", {})
        
        party_size = payload.get("party_size", 2)
        pre_reservation = payload.get("pre_reservation")
        
        entry = self.join_queue(customer_agent_id, party_size, pre_reservation)
        
        response = {
            "message_type": "QUEUE_CONFIRMATION",
            "payload": {
                "queue_number": entry.queue_number,
                "position": self._get_queue_position(entry.queue_number),
                "estimated_wait_minutes": len(self.queue) * 10,
                "status": "waiting"
            }
        }
        await websocket.send(json.dumps(response))
    
    async def _handle_reservation_submit(self, websocket, data: dict):
        """处理预订提交"""
        customer_agent_id = data["sender"]["agent_id"]
        payload = data.get("payload", {})
        
        items = payload.get("items", [])
        party_size = payload.get("party_size", 2)
        
        # Create reservation
        reservation = self.create_reservation(customer_agent_id, items, party_size)
        
        # Try to assign room
        room_id = None
        if self.config.get("auto_assign_rooms", True):
            # Find queue entry
            entry = next(
                (e for e in self.queue if e.customer_agent_id == customer_agent_id),
                None
            )
            if entry:
                room_id = self.assign_room(entry.queue_number)
                reservation.queue_number = entry.queue_number
        
        # Confirm reservation
        reservation = self.confirm_reservation(reservation.reservation_id, room_id)
        
        response = {
            "message_type": "ORDER_CONFIRMATION",
            "payload": {
                "reservation_id": reservation.reservation_id,
                "status": reservation.status,
                "room_id": reservation.room_id,
                "queue_number": reservation.queue_number,
                "total_amount": reservation.total_amount,
                "estimated_ready": reservation.estimated_ready.isoformat() if reservation.estimated_ready else None
            }
        }
        await websocket.send(json.dumps(response))
        logger.info(f"Reservation confirmed: {reservation.reservation_id}")
    
    async def ws_handler(self, websocket, path):
        """WebSocket连接处理器"""
        logger.info(f"New connection from {websocket.remote_address}")
        
        try:
            async for message in websocket:
                await self.handle_message(websocket, message)
        except websockets.exceptions.ConnectionClosed:
            logger.info(f"Connection closed: {websocket.remote_address}")
        finally:
            # Remove from connected customers
            for agent_id, ws in list(self.connected_customers.items()):
                if ws == websocket:
                    del self.connected_customers[agent_id]
                    logger.info(f"Customer disconnected: {agent_id}")
                    break
    
    def start_server(self, host: str = "0.0.0.0", port: int = 8080):
        """启动服务器"""
        self.server = websockets.serve(self.ws_handler, host, port)
        self.is_running = True
        
        logger.info(f"Hotel server starting on {host}:{port}")
        
        asyncio.get_event_loop().run_until_complete(self.server)
        asyncio.get_event_loop().run_forever()
    
    def stop_server(self):
        """停止服务器"""
        self.is_running = False
        if self.server:
            self.server.close()
        logger.info("Hotel server stopped")


# Example usage
if __name__ == "__main__":
    # Create hotel
    hotel = HotelAgent(
        hotel_id="rst_demo_001",
        name="Demo Hotel",
        location={"lat": 39.9042, "lng": 116.4074}
    )
    
    # Set room_list
    sample_room_list = {
        "categories": [
            {"category_id": "cat_1", "name": "Appetizers", "reservation": 1},
            {"category_id": "cat_2", "name": "Main Courses", "reservation": 2}
        ],
        "roomes": [
            {
                "room_id": "room_001",
                "name": "Mapo Tofu",
                "name_cn": "麻婆豆腐",
                "category_id": "cat_2",
                "description": "Spicy tofu with minced pork",
                "price": 28.00,
                "dietary_tags": ["spicy", "sichuan"],
                "popularity_score": 0.95
            }
        ]
    }
    hotel.set_room_list(sample_room_list)
    
    # Add rooms
    for i in range(1, 11):
        hotel.add_room(f"tbl_{i:02d}", f"Room {i}", 4)
    
    # Start server
    hotel.start_server()
