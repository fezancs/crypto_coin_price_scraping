import websocket
import json
import time
from datetime import datetime, timezone
import logging
import threading
from queue import Queue, Empty
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, BulkWriteError
import signal
import sys
from collections import deque
import gzip
import ssl

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class MultiExchangeScraper:
    """High-frequency scraper for major cryptocurrency exchanges"""
    
    def __init__(self, mongo_uri='mongodb://localhost:27017/', db_name='crypto_exchanges'):
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.target_interval_ms = 10
        self.target_interval_s = 0.01
        
        # Exchange configurations - start with the most reliable ones
        self.exchanges = {
            'binance': {
                'ws_url': 'wss://stream.binance.com:9443/ws/btcusdt@ticker',
                'symbol': 'BTCUSDT',
                'active': True
            },
            'kraken': {
                'ws_url': 'wss://ws.kraken.com',
                'symbol': 'XBT/USDT',
                'active': True
            },
            'okx': {
                'ws_url': 'wss://ws.okx.com:8443/ws/v5/public',
                'symbol': 'BTC-USDT',
                'active': True
            },
            'bybit': {
                'ws_url': 'wss://stream.bybit.com/v5/public/spot',
                'symbol': 'BTCUSDT',
                'active': True
            },
            'coinbase': {
                'ws_url': 'wss://ws-feed.pro.coinbase.com',
                'symbol': 'BTC-USD',
                'active': True
            }
        }
        
        # Data management
        self.exchange_data = {}
        self.write_queues = {}
        self.websockets = {}
        self.running = False
        
        # MongoDB
        self.mongo_client = None
        self.db = None
        self.collections = {}
        
        # Statistics
        self.stats = {
            'start_time': None,
            'total_messages': 0,
            'total_documents': 0,
            'exchanges': {}
        }
        
        # Initialize exchange data structures
        for exchange in self.exchanges.keys():
            self.exchange_data[exchange] = {
                'current_ticker': None,
                'last_price': 0,
                'message_count': 0,
                'connected': False
            }
            self.write_queues[exchange] = Queue(maxsize=1000)
            self.stats['exchanges'][exchange] = {
                'messages': 0,
                'documents': 0,
                'last_price': 0,
                'status': 'disconnected'
            }
        
        signal.signal(signal.SIGINT, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        logger.info("🛑 Stopping all exchanges...")
        self.stop()
        sys.exit(0)
    
    def connect_mongodb(self):
        """Connect to MongoDB and setup collections"""
        try:
            self.mongo_client = MongoClient(self.mongo_uri, serverSelectionTimeoutMS=5000)
            self.mongo_client.admin.command('ping')
            logger.info("✅ MongoDB connected")
            
            self.db = self.mongo_client[self.db_name]
            
            # Create collections for each exchange
            for exchange in self.exchanges.keys():
                collection_name = f"{exchange}_btcusdt_10ms"
                self.collections[exchange] = self.db[collection_name]
                
                # Create indexes
                self.collections[exchange].create_index([("timestamp", -1)])
                self.collections[exchange].create_index([("price", 1)])
                
                logger.info(f"📊 Collection ready: {collection_name}")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ MongoDB error: {e}")
            return False
    
    def create_data_point(self, exchange, data_type="generated"):
        """Create standardized data point"""
        timestamp = time.time()
        
        base_point = {
            'timestamp': timestamp,
            'datetime': datetime.fromtimestamp(timestamp, tz=timezone.utc),
            'exchange': exchange,
            'symbol': 'BTCUSDT',
            'data_type': data_type,
            'price': 0.0,
            'bid_price': 0.0,
            'ask_price': 0.0,
            'volume_24h': 0.0,
            'high_24h': 0.0,
            'low_24h': 0.0
        }
        
        # Add exchange-specific data
        ticker = self.exchange_data[exchange]['current_ticker']
        if ticker:
            try:
                if exchange == 'binance':
                    base_point.update({
                        'price': float(ticker.get('c', 0)),
                        'bid_price': float(ticker.get('b', 0)),
                        'ask_price': float(ticker.get('a', 0)),
                        'volume_24h': float(ticker.get('v', 0)),
                        'high_24h': float(ticker.get('h', 0)),
                        'low_24h': float(ticker.get('l', 0))
                    })
                
                elif exchange == 'kraken':
                    c_data = ticker.get('c', [0, 0])
                    b_data = ticker.get('b', [0, 0])
                    a_data = ticker.get('a', [0, 0])
                    v_data = ticker.get('v', [0, 0])
                    h_data = ticker.get('h', [0, 0])
                    l_data = ticker.get('l', [0, 0])
                    
                    base_point.update({
                        'price': float(c_data[0]) if len(c_data) > 0 else 0,
                        'bid_price': float(b_data[0]) if len(b_data) > 0 else 0,
                        'ask_price': float(a_data[0]) if len(a_data) > 0 else 0,
                        'volume_24h': float(v_data[1]) if len(v_data) > 1 else 0,
                        'high_24h': float(h_data[1]) if len(h_data) > 1 else 0,
                        'low_24h': float(l_data[1]) if len(l_data) > 1 else 0
                    })
                
                elif exchange == 'okx':
                    base_point.update({
                        'price': float(ticker.get('last', 0)),
                        'bid_price': float(ticker.get('bidPx', 0)),
                        'ask_price': float(ticker.get('askPx', 0)),
                        'volume_24h': float(ticker.get('vol24h', 0)),
                        'high_24h': float(ticker.get('high24h', 0)),
                        'low_24h': float(ticker.get('low24h', 0))
                    })
                
                elif exchange == 'bybit':
                    base_point.update({
                        'price': float(ticker.get('lastPrice', 0)),
                        'bid_price': float(ticker.get('bid1Price', 0)),
                        'ask_price': float(ticker.get('ask1Price', 0)),
                        'volume_24h': float(ticker.get('volume24h', 0)),
                        'high_24h': float(ticker.get('highPrice24h', 0)),
                        'low_24h': float(ticker.get('lowPrice24h', 0))
                    })
                
                elif exchange == 'coinbase':
                    base_point.update({
                        'price': float(ticker.get('price', 0)),
                        'bid_price': float(ticker.get('best_bid', 0)),
                        'ask_price': float(ticker.get('best_ask', 0)),
                        'volume_24h': float(ticker.get('volume_24h', 0)),
                        'high_24h': float(ticker.get('high_24h', 0)),
                        'low_24h': float(ticker.get('low_24h', 0))
                    })
                
                # Calculate spread
                bid = base_point['bid_price']
                ask = base_point['ask_price']
                if bid > 0 and ask > 0:
                    base_point['spread'] = ask - bid
                    base_point['spread_percent'] = (base_point['spread'] / bid) * 100
                
                # Update stats
                self.exchange_data[exchange]['last_price'] = base_point['price']
                self.stats['exchanges'][exchange]['last_price'] = base_point['price']
                
            except Exception as e:
                logger.debug(f"❌ {exchange} data processing error: {e}")
        
        return base_point
    
    def data_generator(self, exchange):
        """Generate 10ms data points for exchange"""
        logger.info(f"🚀 {exchange.upper()}: Starting data generation")
        
        # Wait for WebSocket data
        wait_count = 0
        while self.running and not self.exchange_data[exchange]['current_ticker'] and wait_count < 30:
            time.sleep(1)
            wait_count += 1
        
        while self.running:
            try:
                start_time = time.time()
                
                data_point = self.create_data_point(exchange, "generated")
                
                if data_point.get('price', 0) > 0:
                    try:
                        self.write_queues[exchange].put_nowait(data_point)
                    except:
                        pass  # Queue full
                
                # Maintain 10ms interval
                elapsed = time.time() - start_time
                sleep_time = max(0, self.target_interval_s - elapsed)
                if sleep_time > 0:
                    time.sleep(sleep_time)
                
            except Exception as e:
                logger.error(f"❌ {exchange} generation error: {e}")
                time.sleep(self.target_interval_s)
    
    def database_writer(self, exchange):
        """Write data to MongoDB"""
        batch = []
        
        while self.running or not self.write_queues[exchange].empty():
            try:
                try:
                    point = self.write_queues[exchange].get(timeout=0.05)
                    batch.append(point)
                except Empty:
                    pass
                
                if len(batch) >= 5:
                    try:
                        result = self.collections[exchange].insert_many(batch, ordered=False)
                        docs_written = len(result.inserted_ids)
                        self.stats['total_documents'] += docs_written
                        self.stats['exchanges'][exchange]['documents'] += docs_written
                        batch.clear()
                    except Exception as e:
                        logger.error(f"❌ {exchange} write error: {e}")
                        batch.clear()
                
            except Exception as e:
                logger.error(f"❌ {exchange} writer error: {e}")
        
        # Final batch
        if batch:
            try:
                result = self.collections[exchange].insert_many(batch, ordered=False)
                self.stats['total_documents'] += len(result.inserted_ids)
            except:
                pass
    
    def create_websocket_handlers(self, exchange):
        """Create WebSocket event handlers"""
        
        def on_message(ws, message):
            try:
                self.stats['total_messages'] += 1
                self.stats['exchanges'][exchange]['messages'] += 1
                
                # Handle compression
                if isinstance(message, bytes):
                    if exchange == 'okx':
                        message = gzip.decompress(message).decode('utf-8')
                    else:
                        message = message.decode('utf-8')
                
                data = json.loads(message)
                
                # Process message based on exchange
                if exchange == 'binance':
                    if 'c' in data:  # Price data present
                        self.exchange_data[exchange]['current_ticker'] = data
                        self.create_real_data_point(exchange, data)
                
                elif exchange == 'kraken':
                    if isinstance(data, list) and len(data) >= 3:
                        if isinstance(data[0], int):  # Channel ID
                            self.exchange_data[exchange]['current_ticker'] = data[1]
                            self.create_real_data_point(exchange, data[1])
                
                elif exchange == 'okx':
                    if 'data' in data:
                        for item in data['data']:
                            if data.get('arg', {}).get('channel') == 'tickers':
                                self.exchange_data[exchange]['current_ticker'] = item
                                self.create_real_data_point(exchange, item)
                
                elif exchange == 'bybit':
                    if 'data' in data and 'tickers' in data.get('topic', ''):
                        self.exchange_data[exchange]['current_ticker'] = data['data']
                        self.create_real_data_point(exchange, data['data'])
                
                elif exchange == 'coinbase':
                    if data.get('type') == 'ticker':
                        self.exchange_data[exchange]['current_ticker'] = data
                        self.create_real_data_point(exchange, data)
                
            except Exception as e:
                logger.error(f"❌ {exchange} message error: {e}")
        
        def on_open(ws):
            logger.info(f"🔌 {exchange.upper()}: Connected")
            self.exchange_data[exchange]['connected'] = True
            self.stats['exchanges'][exchange]['status'] = 'connected'
            self.send_subscription(ws, exchange)
        
        def on_error(ws, error):
            logger.error(f"❌ {exchange.upper()}: Error: {error}")
            self.exchange_data[exchange]['connected'] = False
            self.stats['exchanges'][exchange]['status'] = 'error'
        
        def on_close(ws, close_status_code, close_msg):
            logger.info(f"🔌 {exchange.upper()}: Disconnected")
            self.exchange_data[exchange]['connected'] = False
            self.stats['exchanges'][exchange]['status'] = 'disconnected'
        
        return on_message, on_open, on_error, on_close
    
    def create_real_data_point(self, exchange, ticker_data):
        """Create real data point from WebSocket"""
        try:
            real_point = self.create_data_point(exchange, "real")
            self.write_queues[exchange].put_nowait(real_point)
        except:
            pass
    
    def send_subscription(self, ws, exchange):
        """Send subscription message"""
        try:
            if exchange == 'binance':
                pass  # Already subscribed via URL
            
            elif exchange == 'kraken':
                sub_msg = {
                    "event": "subscribe",
                    "pair": ["XBT/USDT"],
                    "subscription": {"name": "ticker"}
                }
                ws.send(json.dumps(sub_msg))
            
            elif exchange == 'okx':
                sub_msg = {
                    "op": "subscribe",
                    "args": [{"channel": "tickers", "instId": "BTC-USDT"}]
                }
                ws.send(json.dumps(sub_msg))
            
            elif exchange == 'bybit':
                sub_msg = {
                    "op": "subscribe",
                    "args": ["tickers.BTCUSDT"]
                }
                ws.send(json.dumps(sub_msg))
            
            elif exchange == 'coinbase':
                sub_msg = {
                    "type": "subscribe",
                    "product_ids": ["BTC-USD"],
                    "channels": ["ticker"]
                }
                ws.send(json.dumps(sub_msg))
            
            logger.info(f"📡 {exchange.upper()}: Subscribed")
            
        except Exception as e:
            logger.error(f"❌ {exchange} subscription error: {e}")
    
    def start_exchange(self, exchange):
        """Start scraper for specific exchange"""
        try:
            # Create handlers
            on_message, on_open, on_error, on_close = self.create_websocket_handlers(exchange)
            
            # Start data generator
            generator_thread = threading.Thread(target=self.data_generator, args=(exchange,), daemon=True)
            generator_thread.start()
            
            # Start database writer
            writer_thread = threading.Thread(target=self.database_writer, args=(exchange,), daemon=True)
            writer_thread.start()
            
            # Create WebSocket
            ws_url = self.exchanges[exchange]['ws_url']
            self.websockets[exchange] = websocket.WebSocketApp(
                ws_url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )
            
            # Start WebSocket
            ws_thread = threading.Thread(
                target=self.websockets[exchange].run_forever,
                kwargs={'sslopt': {"cert_reqs": ssl.CERT_NONE}},
                daemon=True
            )
            ws_thread.start()
            
            logger.info(f"🚀 {exchange.upper()}: Started")
            
        except Exception as e:
            logger.error(f"❌ {exchange.upper()}: Start error: {e}")
    
    def print_stats(self):
        """Print statistics"""
        if self.stats['start_time']:
            elapsed = time.time() - self.stats['start_time']
            
            logger.info(f"\n📊 MULTI-EXCHANGE STATISTICS (Runtime: {elapsed:.1f}s)")
            logger.info("=" * 60)
            logger.info(f"📨 Total Messages: {self.stats['total_messages']:,}")
            logger.info(f"💾 Total Documents: {self.stats['total_documents']:,}")
            
            total_rate = 0
            prices = {}
            
            for exchange in self.exchanges:
                stats = self.stats['exchanges'][exchange]
                rate = stats['documents'] / elapsed if elapsed > 0 else 0
                total_rate += rate
                
                status_icon = "🟢" if stats['status'] == 'connected' else "🔴"
                
                logger.info(f"{status_icon} {exchange.upper():8s}: "
                           f"{rate:6.1f} docs/sec | "
                           f"Total: {stats['documents']:6,} | "
                           f"Price: ${stats['last_price']:8,.2f}")
                
                if stats['last_price'] > 0:
                    prices[exchange] = stats['last_price']
            
            logger.info(f"\n🚀 COMBINED RATE: {total_rate:.1f} docs/sec")
            
            # Price analysis
            if len(prices) > 1:
                price_values = list(prices.values())
                spread = max(price_values) - min(price_values)
                logger.info(f"💹 Price Spread: ${spread:.2f}")
            
            logger.info("=" * 60)
    
    def run(self):
        """Start all exchange scrapers"""
        try:
            if not self.connect_mongodb():
                return
            
            self.running = True
            self.stats['start_time'] = time.time()
            
            logger.info("🚀 MULTI-EXCHANGE BTC/USDT SCRAPER STARTING")
            logger.info("=" * 50)
            
            # Start all exchanges
            for exchange in self.exchanges:
                if self.exchanges[exchange]['active']:
                    self.start_exchange(exchange)
                    time.sleep(2)  # Stagger startup
            
            # Stats monitoring
            def stats_monitor():
                while self.running:
                    time.sleep(20)
                    self.print_stats()
            
            threading.Thread(target=stats_monitor, daemon=True).start()
            
            logger.info("✅ All scrapers started - monitoring...")
            
            # Keep alive
            while self.running:
                time.sleep(1)
        
        except KeyboardInterrupt:
            logger.info("⚠️ Interrupted by user")
        finally:
            self.stop()
    
    def stop(self):
        """Stop all scrapers"""
        logger.info("🛑 Stopping all scrapers...")
        self.running = False
        
        for ws in self.websockets.values():
            try:
                ws.close()
            except:
                pass
        
        time.sleep(3)
        self.print_stats()
        
        if self.mongo_client:
            self.mongo_client.close()
            logger.info("💾 MongoDB closed")
        
        logger.info("✅ All scrapers stopped")

def main():
    """Main function"""
    logger.info("🌍 MULTI-EXCHANGE BTC/USDT SCRAPER")
    logger.info("=" * 40)
    logger.info("📡 Exchanges: Binance, Kraken, OKX, Bybit, Coinbase")
    logger.info("🎯 Target: 10ms intervals per exchange")
    logger.info("💾 Database: crypto_exchanges")
    logger.info("=" * 40)
    
    scraper = MultiExchangeScraper()
    
    try:
        scraper.run()
    except Exception as e:
        logger.error(f"❌ Scraper error: {e}")

if __name__ == "__main__":
    main()


# Quick verification script to check if data is being saved:
def verify_data():
    """Quick data verification"""
    from pymongo import MongoClient
    
    client = MongoClient('mongodb://localhost:27017/')
    db = client.crypto_exchanges
    
    exchanges = ['binance', 'kraken', 'okx', 'bybit', 'coinbase']
    
    print("🔍 DATA VERIFICATION")
    print("=" * 30)
    
    for exchange in exchanges:
        collection_name = f"{exchange}_btcusdt_10ms"
        try:
            collection = db[collection_name]
            total_docs = collection.count_documents({})
            with_price = collection.count_documents({'price': {'$gt': 0}})
            
            # Latest price
            latest = collection.find({'price': {'$gt': 0}}).sort('timestamp', -1).limit(1)
            latest_doc = next(latest, None)
            price = latest_doc.get('price', 0) if latest_doc else 0
            
            print(f"{exchange.upper():8s}: {total_docs:,} docs | {with_price:,} w/price | ${price:,.2f}")
        
        except Exception as e:
            print(f"{exchange.upper():8s}: Error - {e}")

# Uncomment to run verification:
# verify_data()