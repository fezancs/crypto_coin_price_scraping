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

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class KrakenHighFrequencyBTCScraper:
    def __init__(self, 
                 mongo_uri='mongodb://localhost:27017/',
                 db_name='kraken_hf_data',
                 collection_name='btc_usdt_10ms',
                 target_interval_ms=10,
                 batch_size=5,
                 buffer_size=50):
        """
        High-frequency Kraken BTC/USDT scraper targeting 10ms intervals
        
        Args:
            mongo_uri: MongoDB connection string
            db_name: Database name
            collection_name: Collection for BTC/USDT data
            target_interval_ms: Target interval in milliseconds (default 10ms)
            batch_size: Documents per batch write
            buffer_size: Maximum documents in memory buffer
        """
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.collection_name = collection_name
        self.target_interval_ms = target_interval_ms
        self.target_interval_s = target_interval_ms / 1000.0
        self.batch_size = batch_size
        self.buffer_size = buffer_size
        
        # Kraken WebSocket
        self.ws_url = "wss://ws.kraken.com"
        self.ws = None
        self.running = False
        
        # Data management
        self.write_queue = Queue(maxsize=1000)
        self.data_buffer = deque(maxlen=buffer_size)
        
        # Current market data
        self.current_ticker = None
        self.current_trades = deque(maxlen=10)  # Keep last 10 trades
        self.current_book = None
        self.current_spread = None
        
        # Threading
        self.data_generator_thread = None
        self.data_writer_thread = None
        
        # MongoDB
        self.mongo_client = None
        self.collection = None
        
        # Channel mapping
        self.channels = {}
        
        # Performance stats
        self.stats = {
            'start_time': None,
            'websocket_messages': 0,
            'ticker_updates': 0,
            'trade_updates': 0,
            'book_updates': 0,
            'spread_updates': 0,
            'generated_points': 0,
            'documents_written': 0,
            'write_errors': 0,
            'queue_overflows': 0,
            'avg_generation_interval': 0,
            'last_real_update': None
        }
        
        # Graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle graceful shutdown"""
        logger.info("🛑 Shutdown signal received...")
        self.stop()
    
    def connect_mongodb(self):
        """Connect to MongoDB and setup collection"""
        try:
            self.mongo_client = MongoClient(self.mongo_uri, serverSelectionTimeoutMS=5000)
            self.mongo_client.admin.command('ping')
            logger.info("✅ Connected to MongoDB")
            
            db = self.mongo_client[self.db_name]
            self.collection = db[self.collection_name]
            
            # Create optimized indexes for high-frequency data
            self.collection.create_index([("timestamp", 1)])
            self.collection.create_index([("datetime", -1)])  # Descending for recent data queries
            self.collection.create_index([("data_type", 1)])
            
            logger.info(f"📊 Collection ready: {self.collection_name}")
            return True
            
        except Exception as e:
            logger.error(f"❌ MongoDB connection failed: {e}")
            return False
    
    def subscribe_to_all_channels(self):
        """Subscribe to all relevant Kraken channels for BTC/USDT"""
        try:
            subscriptions = [
                {
                    "event": "subscribe",
                    "pair": ["XBT/USDT"],
                    "subscription": {"name": "ticker"}
                },
                {
                    "event": "subscribe", 
                    "pair": ["XBT/USDT"],
                    "subscription": {"name": "trade"}
                },
                {
                    "event": "subscribe",
                    "pair": ["XBT/USDT"], 
                    "subscription": {"name": "book", "depth": 5}
                },
                {
                    "event": "subscribe",
                    "pair": ["XBT/USDT"],
                    "subscription": {"name": "spread"}
                }
            ]
            
            for sub in subscriptions:
                self.ws.send(json.dumps(sub))
                logger.info(f"📡 Subscribed to {sub['subscription']['name']}")
                time.sleep(0.1)
                
        except Exception as e:
            logger.error(f"❌ Subscription error: {e}")
    
    def create_data_point(self, data_type="generated", extra_data=None):
        """Create a standardized data point"""
        timestamp = time.time()
        
        base_point = {
            'timestamp': timestamp,
            'datetime': datetime.fromtimestamp(timestamp, tz=timezone.utc),
            'symbol': 'BTCUSDT',
            'data_type': data_type,
            'microsecond': int((timestamp % 1) * 1000000)
        }
        
        # Always try to add price data - first from ticker, then from trades
        price_added = False
        
        # Add market data from ticker if available
        if self.current_ticker:
            try:
                ticker = self.current_ticker
                # Kraken ticker format: 'c' = [price, volume] for last trade
                last_price = ticker.get('c', [None, None])[0]
                if last_price is not None:
                    base_point['price'] = float(last_price)
                    price_added = True
                
                # Bid/Ask data
                bid_data = ticker.get('b', [None, None])
                ask_data = ticker.get('a', [None, None])
                
                if bid_data[0] is not None:
                    base_point['bid_price'] = float(bid_data[0])
                    base_point['bid_volume'] = float(bid_data[1]) if bid_data[1] else 0
                
                if ask_data[0] is not None:
                    base_point['ask_price'] = float(ask_data[0])
                    base_point['ask_volume'] = float(ask_data[1]) if ask_data[1] else 0
                
                # 24h stats
                volume_data = ticker.get('v', [None, None])
                if volume_data[1] is not None:
                    base_point['volume_24h'] = float(volume_data[1])
                
                vwap_data = ticker.get('p', [None, None])
                if vwap_data[1] is not None:
                    base_point['vwap_24h'] = float(vwap_data[1])
                
                high_data = ticker.get('h', [None, None])
                if high_data[1] is not None:
                    base_point['high_24h'] = float(high_data[1])
                
                low_data = ticker.get('l', [None, None])
                if low_data[1] is not None:
                    base_point['low_24h'] = float(low_data[1])
                
                open_data = ticker.get('o', [None, None])
                if open_data[1] is not None:
                    base_point['open_24h'] = float(open_data[1])
                
                trades_data = ticker.get('t', [None, None])
                if trades_data[1] is not None:
                    base_point['trades_24h'] = int(trades_data[1])
                
                # Calculate spread if we have bid and ask
                if 'bid_price' in base_point and 'ask_price' in base_point:
                    bid = base_point['bid_price']
                    ask = base_point['ask_price']
                    if bid > 0 and ask > 0:
                        base_point['spread'] = ask - bid
                        base_point['spread_percent'] = (base_point['spread'] / bid) * 100
            
            except Exception as e:
                logger.warning(f"⚠️ Error processing ticker data: {e}")
        
        # If no price from ticker, try to get from latest trade
        if not price_added and self.current_trades:
            try:
                latest_trade = self.current_trades[-1]
                if 'price' in latest_trade:
                    base_point['price'] = latest_trade['price']
                    price_added = True
            except Exception as e:
                logger.warning(f"⚠️ Error getting trade price: {e}")
        
        # If still no price, use a default or log warning
        if not price_added:
            logger.warning("⚠️ No price data available - waiting for WebSocket data...")
            base_point['price'] = 0.0  # Default price
        
        # Add latest trade info if available
        if self.current_trades:
            try:
                latest_trade = self.current_trades[-1]
                base_point.update({
                    'last_trade_price': latest_trade.get('price'),
                    'last_trade_volume': latest_trade.get('volume'),
                    'last_trade_side': latest_trade.get('side'),
                    'last_trade_time': latest_trade.get('timestamp')
                })
            except Exception as e:
                logger.debug(f"Trade data error: {e}")
        
        # Add order book data if available
        if self.current_book:
            try:
                base_point['book_timestamp'] = self.current_book.get('timestamp')
                if self.current_book.get('bids'):
                    base_point['top_bid'] = self.current_book['bids'][0]
                if self.current_book.get('asks'):
                    base_point['top_ask'] = self.current_book['asks'][0]
            except Exception as e:
                logger.debug(f"Book data error: {e}")
        
        # Add spread data if available
        if self.current_spread:
            try:
                base_point.update({
                    'spread_bid': self.current_spread.get('bid'),
                    'spread_ask': self.current_spread.get('ask'),
                    'spread_timestamp': self.current_spread.get('timestamp')
                })
            except Exception as e:
                logger.debug(f"Spread data error: {e}")
        
        # Add any extra data
        if extra_data:
            base_point.update(extra_data)
        
        # Log price information for debugging
        if price_added and self.stats['generated_points'] % 100 == 0:
            logger.info(f"💰 Current BTC/USDT Price: ${base_point.get('price', 'N/A')}")
        
        return base_point
    
    def high_frequency_data_generator(self):
        """Generate data points every 10ms"""
        logger.info(f"🚀 Starting {self.target_interval_ms}ms data generation...")
        logger.info("⏳ Waiting for initial WebSocket data...")
        
        # Wait for initial ticker data
        wait_count = 0
        while self.running and not self.current_ticker and wait_count < 30:
            time.sleep(1)
            wait_count += 1
            logger.info(f"⏳ Waiting for ticker data... ({wait_count}/30)")
        
        if not self.current_ticker:
            logger.warning("⚠️ Starting without ticker data - will use trade data when available")
        else:
            logger.info("✅ Ticker data received - starting high-frequency generation")
        
        last_generation_time = time.time()
        generation_times = deque(maxlen=100)  # Track timing accuracy
        
        while self.running:
            try:
                start_time = time.time()
                
                # Generate data point
                data_point = self.create_data_point("generated")
                
                # Only save if we have meaningful data (price > 0)
                if data_point.get('price', 0) > 0:
                    # Add to buffer and queue for writing
                    self.data_buffer.append(data_point)
                    
                    try:
                        self.write_queue.put_nowait(data_point)
                        self.stats['generated_points'] += 1
                    except:
                        self.stats['queue_overflows'] += 1
                
                # Track timing
                generation_time = time.time()
                interval = generation_time - last_generation_time
                generation_times.append(interval)
                
                if len(generation_times) > 0:
                    self.stats['avg_generation_interval'] = sum(generation_times) / len(generation_times)
                
                last_generation_time = generation_time
                
                # Sleep to maintain target interval
                elapsed = time.time() - start_time
                sleep_time = max(0, self.target_interval_s - elapsed)
                
                if sleep_time > 0:
                    time.sleep(sleep_time)
                else:
                    logger.warning(f"⚠️ Can't maintain {self.target_interval_ms}ms - took {elapsed*1000:.1f}ms")
                
            except Exception as e:
                logger.error(f"❌ Data generation error: {e}")
                time.sleep(self.target_interval_s)
        
        logger.info("🔄 Data generator stopped")
    
    def database_writer_worker(self):
        """Write data to MongoDB in batches"""
        logger.info("💾 Database writer started")
        
        batch = []
        last_write = time.time()
        write_interval = 0.05  # Force write every 50ms maximum
        
        while self.running or not self.write_queue.empty():
            try:
                # Get data with short timeout
                try:
                    data_point = self.write_queue.get(timeout=0.01)
                    batch.append(data_point)
                except Empty:
                    pass
                
                # Write batch if full or time elapsed
                now = time.time()
                should_write = (
                    len(batch) >= self.batch_size or
                    (batch and now - last_write >= write_interval)
                )
                
                if should_write:
                    try:
                        if batch:
                            result = self.collection.insert_many(batch, ordered=False)
                            self.stats['documents_written'] += len(result.inserted_ids)
                            batch.clear()
                            last_write = now
                    
                    except BulkWriteError as e:
                        error_count = len(e.details.get('writeErrors', []))
                        self.stats['write_errors'] += error_count
                        logger.error(f"❌ Bulk write errors: {error_count}")
                        batch.clear()  # Clear batch to prevent re-processing
                    
                    except Exception as e:
                        self.stats['write_errors'] += len(batch)
                        logger.error(f"❌ Write error: {e}")
                        batch.clear()
                
            except Exception as e:
                logger.error(f"❌ Writer worker error: {e}")
                time.sleep(0.01)
        
        # Final batch write
        if batch:
            try:
                result = self.collection.insert_many(batch, ordered=False)
                self.stats['documents_written'] += len(result.inserted_ids)
            except Exception as e:
                logger.error(f"❌ Final batch write error: {e}")
        
        logger.info("💾 Database writer stopped")
    
    def process_websocket_message(self, data):
        """Process WebSocket messages and update current market state"""
        try:
            # Handle subscription confirmations
            if isinstance(data, dict) and 'event' in data:
                if data['event'] == 'subscriptionStatus' and data['status'] == 'subscribed':
                    channel_id = data['channelID']
                    channel_name = data['subscription']['name']
                    self.channels[channel_id] = channel_name
                    logger.info(f"✅ Channel {channel_id}: {channel_name}")
                return
            
            # Handle data messages
            if isinstance(data, list) and len(data) >= 3:
                channel_id = data[0]
                channel_name = self.channels.get(channel_id)
                
                if not channel_name:
                    return
                
                self.stats['websocket_messages'] += 1
                
                if channel_name == 'ticker':
                    self.current_ticker = data[1]
                    self.stats['ticker_updates'] += 1
                    self.stats['last_real_update'] = time.time()
                    
                    # Log the first ticker update for debugging
                    if self.stats['ticker_updates'] == 1:
                        logger.info(f"✅ First ticker data received: {data[1]}")
                    
                    # Create real data point for ticker updates
                    real_point = self.create_data_point("ticker", {
                        'ticker_data': data[1]
                    })
                    
                    # Log price for debugging
                    price = real_point.get('price', 0)
                    if price > 0 and self.stats['ticker_updates'] % 5 == 0:
                        logger.info(f"💰 Ticker Update #{self.stats['ticker_updates']}: BTC/USDT = ${price:,.2f}")
                    
                    try:
                        self.write_queue.put_nowait(real_point)
                    except:
                        self.stats['queue_overflows'] += 1
                
                elif channel_name == 'trade':
                    trades = data[1]
                    for trade_data in trades:
                        trade_info = {
                            'price': float(trade_data[0]),
                            'volume': float(trade_data[1]),
                            'timestamp': float(trade_data[2]),
                            'side': trade_data[3],
                            'order_type': trade_data[4]
                        }
                        self.current_trades.append(trade_info)
                    
                    self.stats['trade_updates'] += len(trades)
                    self.stats['last_real_update'] = time.time()
                
                elif channel_name == 'book':
                    book_data = data[1]
                    self.current_book = {
                        'timestamp': time.time(),
                        'bids': [],
                        'asks': []
                    }
                    
                    # Process bids and asks
                    for key in ['bs', 'b']:  # bs = snapshot, b = update
                        if key in book_data:
                            for bid in book_data[key]:
                                self.current_book['bids'].append({
                                    'price': float(bid[0]),
                                    'volume': float(bid[1]),
                                    'timestamp': float(bid[2]) if len(bid) > 2 else time.time()
                                })
                    
                    for key in ['as', 'a']:  # as = snapshot, a = update
                        if key in book_data:
                            for ask in book_data[key]:
                                self.current_book['asks'].append({
                                    'price': float(ask[0]),
                                    'volume': float(ask[1]),
                                    'timestamp': float(ask[2]) if len(ask) > 2 else time.time()
                                })
                    
                    self.stats['book_updates'] += 1
                
                elif channel_name == 'spread':
                    spread_data = data[1]
                    self.current_spread = {
                        'bid': float(spread_data[0]),
                        'ask': float(spread_data[1]),
                        'timestamp': float(spread_data[2]),
                        'bid_volume': float(spread_data[3]),
                        'ask_volume': float(spread_data[4])
                    }
                    self.stats['spread_updates'] += 1
        
        except Exception as e:
            logger.error(f"❌ Message processing error: {e}")
    
    def on_message(self, ws, message):
        """WebSocket message handler"""
        try:
            data = json.loads(message)
            self.process_websocket_message(data)
        except Exception as e:
            logger.error(f"❌ WebSocket message error: {e}")
    
    def on_error(self, ws, error):
        """WebSocket error handler"""
        logger.error(f"❌ WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        """WebSocket close handler"""
        logger.info(f"🔌 WebSocket closed: {close_status_code} - {close_msg}")
    
    def on_open(self, ws):
        """WebSocket open handler"""
        logger.info("🔌 WebSocket connected to Kraken")
        threading.Thread(target=self.subscribe_to_all_channels, daemon=True).start()
    
    def print_performance_stats(self):
        """Print comprehensive performance statistics"""
        if not self.stats['start_time']:
            return
        
        elapsed = time.time() - self.stats['start_time']
        
        logger.info("\n" + "="*60)
        logger.info("📊 KRAKEN HIGH-FREQUENCY BTC/USDT PERFORMANCE")
        logger.info("="*60)
        logger.info(f"⏱️  Runtime: {elapsed:.1f} seconds")
        logger.info(f"🎯 Target Interval: {self.target_interval_ms}ms")
        logger.info(f"📈 Actual Avg Interval: {self.stats['avg_generation_interval']*1000:.1f}ms")
        
        # Data rates
        total_points = self.stats['generated_points']
        actual_rate = total_points / elapsed if elapsed > 0 else 0
        target_rate = 1000 / self.target_interval_ms
        
        logger.info(f"🚀 Target Rate: {target_rate:.1f} points/sec")
        logger.info(f"📊 Actual Rate: {actual_rate:.1f} points/sec")
        logger.info(f"🎯 Rate Achievement: {(actual_rate/target_rate)*100:.1f}%")
        
        # WebSocket data
        logger.info(f"\n📡 WebSocket Data:")
        logger.info(f"   Total Messages: {self.stats['websocket_messages']}")
        logger.info(f"   Ticker Updates: {self.stats['ticker_updates']}")
        logger.info(f"   Trade Updates: {self.stats['trade_updates']}")
        logger.info(f"   Book Updates: {self.stats['book_updates']}")
        logger.info(f"   Spread Updates: {self.stats['spread_updates']}")
        
        # Generation and storage
        logger.info(f"\n💾 Data Generation & Storage:")
        logger.info(f"   Generated Points: {self.stats['generated_points']:,}")
        logger.info(f"   Documents Written: {self.stats['documents_written']:,}")
        logger.info(f"   Write Rate: {self.stats['documents_written']/elapsed:.1f} docs/sec")
        logger.info(f"   Queue Size: {self.write_queue.qsize()}")
        
        # Errors and performance
        logger.info(f"\n⚠️  Performance Issues:")
        logger.info(f"   Write Errors: {self.stats['write_errors']}")
        logger.info(f"   Queue Overflows: {self.stats['queue_overflows']}")
        
        # Current market data
        if self.current_ticker:
            price = float(self.current_ticker.get('c', [0])[0])
            bid = float(self.current_ticker.get('b', [0])[0])
            ask = float(self.current_ticker.get('a', [0])[0])
            logger.info(f"\n💰 Current BTC/USDT:")
            logger.info(f"   Price: ${price:,.2f}")
            logger.info(f"   Bid: ${bid:,.2f}")
            logger.info(f"   Ask: ${ask:,.2f}")
            logger.info(f"   Spread: ${ask-bid:.2f} ({((ask-bid)/bid)*100:.4f}%)")
        
        logger.info("="*60)
    
    def run(self):
        """Start the high-frequency scraper"""
        try:
            # Connect to MongoDB
            if not self.connect_mongodb():
                return False
            
            self.running = True
            self.stats['start_time'] = time.time()
            
            logger.info("🚀 Starting Kraken High-Frequency BTC/USDT Scraper")
            logger.info(f"🎯 Target: {self.target_interval_ms}ms intervals")
            logger.info(f"💾 Database: {self.db_name}.{self.collection_name}")
            
            # Start worker threads
            self.data_generator_thread = threading.Thread(
                target=self.high_frequency_data_generator, daemon=True
            )
            self.data_writer_thread = threading.Thread(
                target=self.database_writer_worker, daemon=True
            )
            
            self.data_generator_thread.start()
            self.data_writer_thread.start()
            
            # Start performance monitoring
            def stats_monitor():
                while self.running:
                    time.sleep(15)  # Print stats every 15 seconds
                    self.print_performance_stats()
            
            stats_thread = threading.Thread(target=stats_monitor, daemon=True)
            stats_thread.start()
            
            # Start WebSocket connection
            self.ws = websocket.WebSocketApp(
                self.ws_url,
                on_open=self.on_open,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close
            )
            
            logger.info("🔌 Connecting to Kraken WebSocket...")
            self.ws.run_forever(ping_interval=20, ping_timeout=10)
            
        except KeyboardInterrupt:
            logger.info("⚠️ Interrupted by user")
        except Exception as e:
            logger.error(f"❌ Runtime error: {e}")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the scraper gracefully"""
        logger.info("🛑 Stopping Kraken high-frequency scraper...")
        self.running = False
        
        if self.ws:
            self.ws.close()
        
        # Wait for threads to finish
        time.sleep(2)
        
        # Final stats
        self.print_performance_stats()
        
        # Close MongoDB
        if self.mongo_client:
            self.mongo_client.close()
            logger.info("💾 MongoDB connection closed")
        
        logger.info("✅ Kraken scraper stopped successfully")

def main():
    """Run Kraken high-frequency BTC/USDT scraper"""
    
    config = {
        'mongo_uri': 'mongodb://localhost:27017/',
        'db_name': 'kraken_hf_data',
        'collection_name': 'btc_usdt_10ms',
        'target_interval_ms': 10,  # 10ms target
        'batch_size': 3,           # Very small batches for low latency
        'buffer_size': 100         # Keep 100 recent points in memory
    }
    
    logger.info("🚀 Kraken High-Frequency BTC/USDT Data Collector")
    logger.info("="*50)
    logger.info(f"🎯 Target Frequency: Every {config['target_interval_ms']}ms")
    logger.info(f"💾 Database: {config['db_name']}")
    logger.info(f"📊 Collection: {config['collection_name']}")
    logger.info("🔥 Capturing: Ticker, Trades, Order Book, Spread")
    logger.info("⚡ Mode: Real WebSocket + Interpolated data")
    logger.info("="*50)
    
    scraper = KrakenHighFrequencyBTCScraper(**config)
    
    try:
        scraper.run()
    except Exception as e:
        logger.error(f"❌ Failed to start scraper: {e}")

if __name__ == "__main__":
    main()

# Quick Data Verification Script:
"""
# Run this script to check if data is being saved with prices:

from pymongo import MongoClient
from datetime import datetime, timedelta

def verify_data():
    client = MongoClient('mongodb://localhost:27017/')
    db = client.kraken_hf_data
    collection = db.btc_usdt_10ms
    
    print("🔍 VERIFYING KRAKEN BTC/USDT DATA...")
    print("="*50)
    
    # Check total documents
    total_docs = collection.count_documents({})
    print(f"📊 Total Documents: {total_docs:,}")
    
    # Check recent data (last 5 minutes)
    five_min_ago = datetime.utcnow() - timedelta(minutes=5)
    recent_count = collection.count_documents({'datetime': {'$gte': five_min_ago}})
    print(f"📈 Recent Documents (5min): {recent_count:,}")
    
    # Check documents with prices
    with_price = collection.count_documents({'price': {'$gt': 0}})
    print(f"💰 Documents with Price > 0: {with_price:,}")
    
    if total_docs > 0:
        print(f"💹 Price Data Coverage: {(with_price/total_docs)*100:.1f}%")
    
    # Show latest 5 documents
    print("\\n📋 LATEST 5 DOCUMENTS:")
    print("-" * 50)
    
    latest_docs = list(collection.find().sort('timestamp', -1).limit(5))
    for i, doc in enumerate(latest_docs, 1):
        price = doc.get('price', 'N/A')
        data_type = doc.get('data_type', 'unknown')
        dt = doc.get('datetime', 'N/A')
        
        print(f"{i}. {dt} | Price: ${price} | Type: {data_type}")
    
    # Show price statistics
    if with_price > 0:
        pipeline = [
            {'$match': {'price': {'$gt': 0}}},
            {'$group': {
                '_id': None,
                'avg_price': {'$avg': '$price'},
                'min_price': {'$min': '$price'},
                'max_price': {'$max': '$price'},
                'latest_price': {'$last': '$price'}
            }}
        ]
        
        stats = list(collection.aggregate(pipeline))
        if stats:
            s = stats[0]
            print("\\n💹 PRICE STATISTICS:")
            print("-" * 30)
            print(f"Latest: ${s.get('latest_price', 0):,.2f}")
            print(f"Average: ${s.get('avg_price', 0):,.2f}")
            print(f"Range: ${s.get('min_price', 0):,.2f} - ${s.get('max_price', 0):,.2f}")
    
    # Check data types
    pipeline = [
        {'$group': {'_id': '$data_type', 'count': {'$sum': 1}}},
        {'$sort': {'count': -1}}
    ]
    
    data_types = list(collection.aggregate(pipeline))
    if data_types:
        print("\\n📊 DATA TYPES:")
        print("-" * 20)
        for dt in data_types:
            print(f"{dt['_id']}: {dt['count']:,} documents")
    
    print("\\n" + "="*50)
    
    # Real-time monitoring
    print("🔄 MONITORING LIVE DATA (Press Ctrl+C to stop)...")
    import time
    
    try:
        last_count = collection.count_documents({})
        while True:
            time.sleep(5)
            current_count = collection.count_documents({})
            new_docs = current_count - last_count
            
            # Get latest price
            latest = collection.find().sort('timestamp', -1).limit(1)
            latest_doc = next(latest, {})
            price = latest_doc.get('price', 0)
            data_type = latest_doc.get('data_type', 'unknown')
            
            print(f"⚡ +{new_docs} docs | Price: ${price:,.2f} | Type: {data_type}")
            last_count = current_count
            
    except KeyboardInterrupt:
        print("\\n✅ Monitoring stopped")

if __name__ == "__main__":
    verify_data()
"""
"""
from pymongo import MongoClient
from datetime import datetime, timedelta
import matplotlib.pyplot as plt
import pandas as pd

client = MongoClient('mongodb://localhost:27017/')
db = client.kraken_hf_data
collection = db.btc_usdt_10ms

# Get data from last minute
one_minute_ago = datetime.utcnow() - timedelta(minutes=1)
recent_data = list(collection.find({
    'datetime': {'$gte': one_minute_ago}
}).sort('timestamp', 1))

print(f"Data points in last minute: {len(recent_data)}")

# Analyze data frequency
if len(recent_data) > 1:
    timestamps = [d['timestamp'] for d in recent_data]
    intervals = [timestamps[i] - timestamps[i-1] for i in range(1, len(timestamps))]
    avg_interval = sum(intervals) / len(intervals)
    print(f"Average interval: {avg_interval*1000:.1f}ms")
    print(f"Target achievement: {(0.01/avg_interval)*100:.1f}%")

# Price analysis
prices = [d.get('price', 0) for d in recent_data if d.get('price')]
if prices:
    print(f"Price range: ${min(prices):.2f} - ${max(prices):.2f}")
    print(f"Price volatility: ${max(prices) - min(prices):.2f}")

# Data type breakdown
real_data = [d for d in recent_data if d.get('data_type') == 'ticker']
generated_data = [d for d in recent_data if d.get('data_type') == 'generated']

print(f"Real updates: {len(real_data)}")
print(f"Generated points: {len(generated_data)}")
print(f"Data efficiency: {len(real_data)}/{len(recent_data)} real ({len(real_data)/len(recent_data)*100:.1f}%)")

# Real-time monitoring function
def monitor_live_data():
    \"\"\"Monitor live data stream\"\"\"
    import time
    last_count = 0
    
    while True:
        try:
            # Count documents from last 10 seconds
            ten_seconds_ago = datetime.utcnow() - timedelta(seconds=10)
            current_count = collection.count_documents({
                'datetime': {'$gte': ten_seconds_ago}
            })
            
            new_documents = current_count - last_count
            rate = new_documents / 10  # per second
            
            # Get latest price
            latest = collection.find().sort('timestamp', -1).limit(1)
            latest_doc = next(latest, {})
            price = latest_doc.get('price', 0)
            
            print(f"Rate: {rate:.1f} docs/sec | Price: ${price:.2f} | Queue efficiency")
            
            last_count = current_count
            time.sleep(10)
            
        except KeyboardInterrupt:
            break
        except Exception as e:
            print(f"Monitor error: {e}")
            time.sleep(10)

# Uncomment to run live monitoring:
# monitor_live_data()

# Export to CSV for analysis
def export_recent_data():
    \"\"\"Export recent data to CSV\"\"\"
    recent = list(collection.find().sort('timestamp', -1).limit(6000))  # Last minute at 100Hz
    df = pd.DataFrame(recent)
    df.to_csv('kraken_btc_10ms_data.csv', index=False)
    print(f"Exported {len(recent)} records to CSV")

# export_recent_data()
"""