import websocket
import json
import time
from datetime import datetime, timezone
import logging
import threading
from queue import Queue
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, BulkWriteError
import signal
import sys

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BinanceMongoScraper:
    def __init__(self, 
                 symbols=['btcusdt'],
                 mongo_uri='mongodb://localhost:27017/',
                 db_name='binance_data',
                 collection_prefix='ticker_',
                 batch_size=100,
                 flush_interval=1.0):
        """
        Initialize Binance WebSocket scraper with MongoDB storage
        
        Args:
            symbols: List of trading pairs (lowercase)
            mongo_uri: MongoDB connection string
            db_name: Database name
            collection_prefix: Prefix for collection names
            batch_size: Number of documents to batch before inserting
            flush_interval: Time interval to force flush buffer (seconds)
        """
        self.symbols = [s.lower() for s in symbols]
        self.mongo_uri = mongo_uri
        self.db_name = db_name
        self.collection_prefix = collection_prefix
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        
        # WebSocket URL for multiple streams
        if len(self.symbols) == 1:
            self.ws_url = f"wss://stream.binance.com:9443/ws/{self.symbols[0]}@ticker"
        else:
            streams = '/'.join([f"{symbol}@ticker" for symbol in self.symbols])
            self.ws_url = f"wss://stream.binance.com:9443/stream?streams={streams}"
        
        # Data processing
        self.data_queue = Queue()
        self.running = False
        self.ws = None
        
        # MongoDB connection
        self.mongo_client = None
        self.db = None
        self.collections = {}
        
        # Statistics
        self.stats = {
            'messages_received': 0,
            'documents_saved': 0,
            'errors': 0,
            'start_time': None
        }
        
        # Graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle graceful shutdown"""
        logger.info("Received shutdown signal. Cleaning up...")
        self.stop()
    
    def connect_mongodb(self):
        """Connect to MongoDB and setup collections"""
        try:
            self.mongo_client = MongoClient(self.mongo_uri, serverSelectionTimeoutMS=5000)
            # Test connection
            self.mongo_client.admin.command('ping')
            logger.info("Connected to MongoDB successfully")
            
            self.db = self.mongo_client[self.db_name]
            
            # Create collections for each symbol
            for symbol in self.symbols:
                collection_name = f"{self.collection_prefix}{symbol}"
                self.collections[symbol] = self.db[collection_name]
                
                # Create indexes for better query performance
                self.collections[symbol].create_index([("timestamp", 1)])
                self.collections[symbol].create_index([("datetime", 1)])
                logger.info(f"Setup collection: {collection_name}")
            
            return True
            
        except ConnectionFailure as e:
            logger.error(f"Failed to connect to MongoDB: {e}")
            return False
        except Exception as e:
            logger.error(f"MongoDB setup error: {e}")
            return False
    
    def process_ticker_data(self, data):
        """Process ticker data from WebSocket"""
        try:
            # Handle both single stream and multi-stream formats
            if 'stream' in data:
                # Multi-stream format
                stream_data = data['data']
                symbol = data['stream'].split('@')[0]
            else:
                # Single stream format
                stream_data = data
                symbol = stream_data['s'].lower()
            
            timestamp = time.time()
            
            document = {
                'timestamp': timestamp,
                'datetime': datetime.fromtimestamp(timestamp, tz=timezone.utc),
                'symbol': stream_data['s'],
                'event_type': stream_data['e'],
                'event_time': datetime.fromtimestamp(stream_data['E'] / 1000, tz=timezone.utc),
                'price_change': float(stream_data['p']),
                'price_change_percent': float(stream_data['P']),
                'weighted_avg_price': float(stream_data['w']),
                'prev_close_price': float(stream_data['x']),
                'current_price': float(stream_data['c']),
                'close_qty': float(stream_data['Q']),
                'best_bid_price': float(stream_data['b']),
                'best_bid_qty': float(stream_data['B']),
                'best_ask_price': float(stream_data['a']),
                'best_ask_qty': float(stream_data['A']),
                'open_price': float(stream_data['o']),
                'high_price': float(stream_data['h']),
                'low_price': float(stream_data['l']),
                'volume': float(stream_data['v']),
                'quote_volume': float(stream_data['q']),
                'open_time': datetime.fromtimestamp(stream_data['O'] / 1000, tz=timezone.utc),
                'close_time': datetime.fromtimestamp(stream_data['C'] / 1000, tz=timezone.utc),
                'first_trade_id': stream_data['F'],
                'last_trade_id': stream_data['L'],
                'trade_count': stream_data['n']
            }
            
            return symbol, document
            
        except Exception as e:
            logger.error(f"Error processing ticker data: {e}")
            return None, None
    
    def data_processor_thread(self):
        """Background thread to process and save data to MongoDB"""
        buffers = {symbol: [] for symbol in self.symbols}
        last_flush = time.time()
        
        while self.running or not self.data_queue.empty():
            try:
                # Get data from queue with timeout
                try:
                    symbol, document = self.data_queue.get(timeout=0.1)
                except:
                    # Check if we should flush buffers due to time
                    if time.time() - last_flush >= self.flush_interval:
                        self.flush_buffers(buffers)
                        last_flush = time.time()
                    continue
                
                if symbol and document:
                    buffers[symbol].append(document)
                    
                    # Check if buffer is full
                    if len(buffers[symbol]) >= self.batch_size:
                        self.save_batch(symbol, buffers[symbol])
                        buffers[symbol] = []
                
                # Periodic flush based on time
                if time.time() - last_flush >= self.flush_interval:
                    self.flush_buffers(buffers)
                    last_flush = time.time()
                
            except Exception as e:
                logger.error(f"Error in data processor: {e}")
                self.stats['errors'] += 1
        
        # Final flush when stopping
        self.flush_buffers(buffers)
        logger.info("Data processor thread stopped")
    
    def flush_buffers(self, buffers):
        """Flush all non-empty buffers to MongoDB"""
        for symbol, buffer in buffers.items():
            if buffer:
                self.save_batch(symbol, buffer)
                buffers[symbol] = []
    
    def save_batch(self, symbol, documents):
        """Save a batch of documents to MongoDB"""
        try:
            if documents and symbol in self.collections:
                result = self.collections[symbol].insert_many(documents, ordered=False)
                self.stats['documents_saved'] += len(result.inserted_ids)
                logger.debug(f"Saved {len(documents)} documents for {symbol.upper()}")
                
        except BulkWriteError as e:
            logger.error(f"Bulk write error for {symbol}: {e.details}")
            self.stats['errors'] += 1
        except Exception as e:
            logger.error(f"Error saving batch for {symbol}: {e}")
            self.stats['errors'] += 1
    
    def on_message(self, ws, message):
        """WebSocket message handler"""
        try:
            data = json.loads(message)
            symbol, document = self.process_ticker_data(data)
            
            if symbol and document:
                self.data_queue.put((symbol, document))
                self.stats['messages_received'] += 1
                
                # Log every 100 messages
                if self.stats['messages_received'] % 100 == 0:
                    logger.info(f"Received {self.stats['messages_received']} messages. "
                              f"Latest {symbol.upper()}: ${document['current_price']:.2f}")
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            self.stats['errors'] += 1
    
    def on_error(self, ws, error):
        """WebSocket error handler"""
        logger.error(f"WebSocket error: {error}")
        self.stats['errors'] += 1
    
    def on_close(self, ws, close_status_code, close_msg):
        """WebSocket close handler"""
        logger.info(f"WebSocket connection closed. Code: {close_status_code}, Message: {close_msg}")
    
    def on_open(self, ws):
        """WebSocket open handler"""
        logger.info(f"WebSocket connection opened for symbols: {[s.upper() for s in self.symbols]}")
    
    def print_stats(self):
        """Print current statistics"""
        if self.stats['start_time']:
            elapsed = time.time() - self.stats['start_time']
            msg_rate = self.stats['messages_received'] / elapsed if elapsed > 0 else 0
            
            logger.info(f"\n--- Statistics ---")
            logger.info(f"Runtime: {elapsed:.1f} seconds")
            logger.info(f"Messages received: {self.stats['messages_received']}")
            logger.info(f"Documents saved: {self.stats['documents_saved']}")
            logger.info(f"Errors: {self.stats['errors']}")
            logger.info(f"Message rate: {msg_rate:.1f} msg/sec")
            logger.info(f"Queue size: {self.data_queue.qsize()}")
    
    def run(self):
        """Start the scraper"""
        try:
            # Connect to MongoDB
            if not self.connect_mongodb():
                return False
            
            self.running = True
            self.stats['start_time'] = time.time()
            
            # Start data processor thread
            processor_thread = threading.Thread(target=self.data_processor_thread, daemon=True)
            processor_thread.start()
            
            # Start statistics thread
            def stats_printer():
                while self.running:
                    time.sleep(30)  # Print stats every 30 seconds
                    self.print_stats()
            
            stats_thread = threading.Thread(target=stats_printer, daemon=True)
            stats_thread.start()
            
            # Setup WebSocket
            self.ws = websocket.WebSocketApp(
                self.ws_url,
                on_open=self.on_open,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close
            )
            
            logger.info("Starting WebSocket connection...")
            self.ws.run_forever(ping_interval=20, ping_timeout=10)
            
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        except Exception as e:
            logger.error(f"Error in main loop: {e}")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the scraper gracefully"""
        logger.info("Stopping scraper...")
        self.running = False
        
        if self.ws:
            self.ws.close()
        
        # Wait a moment for final data processing
        time.sleep(2)
        
        # Print final statistics
        self.print_stats()
        
        # Close MongoDB connection
        if self.mongo_client:
            self.mongo_client.close()
            logger.info("MongoDB connection closed")
        
        logger.info("Scraper stopped successfully")

def main():
    """Main function with example usage"""
    
    # Configuration
    config = {
        'symbols': ['btcusdt'],  # Multiple symbols
        'mongo_uri': 'mongodb://localhost:27017/',
        'db_name': 'binance_data',
        'collection_prefix': 'ticker_',
        'batch_size': 50,  # Smaller batches for faster writes
        'flush_interval': 0.5  # Flush every 500ms
    }
    
    # Create and run scraper
    scraper = BinanceMongoScraper(**config)
    
    try:
        scraper.run()
    except Exception as e:
        logger.error(f"Failed to start scraper: {e}")

if __name__ == "__main__":
    main()

# MongoDB Query Examples:
"""
# Connect to MongoDB and query data:

from pymongo import MongoClient
from datetime import datetime, timedelta

client = MongoClient('mongodb://localhost:27017/')
db = client.binance_data

# Get latest 10 prices for BTC/USDT
latest_prices = db.ticker_btcusdt.find().sort('timestamp', -1).limit(10)
for price in latest_prices:
    print(f"{price['datetime']}: ${price['current_price']:.2f}")

# Get prices from last hour
one_hour_ago = datetime.utcnow() - timedelta(hours=1)
recent_data = db.ticker_btcusdt.find({
    'datetime': {'$gte': one_hour_ago}
}).sort('timestamp', 1)

# Calculate price statistics
pipeline = [
    {'$match': {'datetime': {'$gte': one_hour_ago}}},
    {'$group': {
        '_id': None,
        'avg_price': {'$avg': '$current_price'},
        'min_price': {'$min': '$current_price'},
        'max_price': {'$max': '$current_price'},
        'count': {'$sum': 1}
    }}
]

stats = list(db.ticker_btcusdt.aggregate(pipeline))
print(f"Stats: {stats[0] if stats else 'No data'}")
"""