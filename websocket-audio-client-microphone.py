"""
================================================================================
WEBSOCKET AUDIO CLIENT WITH REAL-TIME MICROPHONE STREAMING
================================================================================

OVERVIEW:
--------
This program implements a WebSocket client that captures real-time audio from the 
microphone and streams it to a Voice Live WebSocket server for processing. It acts 
as the frontend audio interface, handling bidirectional audio streaming: capturing 
user speech and playing back AI-generated voice responses.

This client is designed to work in tandem with the voice-live-websocket-server.py 
server, which processes the audio through Azure VoiceLive SDK and can invoke 
functions (like querying Cosmos DB for billing information).

CLIENT-SERVER RELATIONSHIP:
--------------------------
This client (websocket-audio-client-microphone.py) and the server 
(voice-live-websocket-server.py) form a distributed voice assistant architecture:

CLIENT RESPONSIBILITIES (This Program):
- Capture audio from local microphone in real-time
- Stream captured audio chunks to the server via WebSocket
- Receive processed audio responses from the server
- Play back AI voice responses through local speakers
- Handle user interruptions (barge-in) by clearing playback queue
- Provide local audio device management and status feedback

SERVER RESPONSIBILITIES (voice-live-websocket-server.py):
- Accept WebSocket connections from clients
- Forward client audio to Azure VoiceLive SDK
- Manage VoiceLive session and configuration
- Handle Voice Activity Detection (VAD) for turn management
- Execute function calls (e.g., Cosmos DB queries)
- Return synthesized audio responses to client
- Process transcriptions and manage conversation state

COMMUNICATION PROTOCOL:
----------------------
The client and server communicate via JSON messages over WebSocket:

CLIENT → SERVER Messages:
1. audio_chunk:
   {
     "type": "audio_chunk",
     "data": "<base64-encoded PCM16 audio>"
   }
   - Sent continuously during microphone capture
   - Chunks are 50ms of audio (1200 samples at 24kHz)

2. end_of_stream (optional):
   {
     "type": "end_of_stream"
   }
   - Signals end of audio input stream

SERVER → CLIENT Messages:
1. ready:
   {
     "type": "ready",
     "message": "Voice Live server ready"
   }
   - Initial handshake confirming server is ready

2. audio_response:
   {
     "type": "audio_response",
     "data": "<base64-encoded PCM16 audio>",
     "format": "pcm16",
     "sample_rate": 24000,
     "channels": 1
   }
   - AI-generated voice response audio chunks

3. status:
   {
     "type": "status",
     "message": "<status message>"
   }
   - Server status updates (e.g., "Listening...", "Processing...")
   - "Listening..." triggers playback queue clearing for barge-in

SYSTEM ARCHITECTURE:
-------------------
The client uses a multi-threaded async architecture:

1. MAIN ASYNC THREAD:
   - Manages WebSocket connection
   - Coordinates audio capture and playback
   - Handles message sending and receiving

2. AUDIO CAPTURE THREAD:
   - sounddevice input stream callback (background thread)
   - Captures microphone audio continuously
   - Converts numpy arrays to bytes
   - Bridges to async loop via run_coroutine_threadsafe()
   - Sends audio chunks to server

3. AUDIO PLAYBACK THREAD:
   - sounddevice output stream callback (background thread)
   - Retrieves audio from playback queue
   - Handles queue management and buffer underruns
   - Plays received audio through speakers

4. RECEIVE WORKER (Async Task):
   - Continuously receives messages from server
   - Processes audio_response messages
   - Queues audio for playback
   - Handles status messages and barge-in signals

AUDIO FLOW:
----------
CAPTURE PATH (User → Server):
1. Microphone captures audio → audio_callback()
2. Convert numpy array to bytes
3. Base64 encode audio data
4. Send JSON message to server via WebSocket
5. Server forwards to Azure VoiceLive

PLAYBACK PATH (Server → User):
1. Server sends audio_response message
2. receive_audio_worker() receives message
3. Base64 decode audio data
4. Queue audio bytes in playback_queue
5. _playback_callback() retrieves from queue
6. Convert bytes to numpy array
7. Output to speakers via sounddevice

INTERRUPTION HANDLING (BARGE-IN):
---------------------------------
When the user starts speaking while the AI is responding:
1. Server detects speech via VAD
2. Server sends status message "Listening..."
3. Client receives status and calls clear_playback_queue()
4. Playback queue is drained, stopping AI response
5. User's new speech is captured and sent to server
6. Server cancels ongoing VoiceLive response
7. New conversation turn begins

AUDIO SPECIFICATIONS:
--------------------
- Format: PCM16 (16-bit signed integer)
- Sample Rate: 24kHz (24,000 Hz)
- Channels: Mono (1 channel)
- Chunk Size: 1200 samples (50ms at 24kHz)
- Bytes per Chunk: 2400 bytes (1200 samples × 2 bytes/sample)
- Encoding: Base64 for transmission over WebSocket

THREADING AND ASYNC COORDINATION:
---------------------------------
The program bridges synchronous audio callbacks with async WebSocket:

1. sounddevice callbacks run in separate audio threads
2. asyncio event loop stored in self.loop
3. asyncio.run_coroutine_threadsafe() bridges threads to async
4. queue.Queue provides thread-safe playback buffer
5. Async receive_audio_worker() populates playback queue
6. Audio callback drains playback queue in audio thread

NETWORK CONFIGURATION:
---------------------
Default Connection:
- Protocol: WebSocket (ws://)
- Host: localhost
- Port: 8765
- URI: ws://localhost:8765

Configurable via --server-uri argument

LOGGING SYSTEM:
--------------
- Log file: logs/{timestamp}_websocket_client_mic.log
- Logs connection events, audio transmission, errors
- Separate from server logs for troubleshooting

USE CASES:
---------
1. REMOTE VOICE ASSISTANT:
   - Client runs on user's machine with microphone/speakers
   - Server runs on powerful machine or cloud with GPU
   - Distributes audio I/O from AI processing

2. NETWORK-BASED VOICE INTERFACE:
   - Multiple clients can connect to single server
   - Centralized AI processing and function calling
   - Scalable architecture for voice applications

3. TESTING AND DEVELOPMENT:
   - Test VoiceLive integration without local SDK setup
   - Debug audio streaming issues separately from AI logic
   - Simulate different network conditions

REQUIREMENTS:
------------
- Python 3.8+
- Packages: websockets, sounddevice, numpy
- Functional microphone and speakers
- Network access to WebSocket server
- Server must be running (voice-live-websocket-server.py)

WORKFLOW:
--------
1. Start server: python voice-live-websocket-server.py
2. Start client: python websocket-audio-client-microphone.py
3. Client connects to server via WebSocket
4. Server confirms ready
5. Client begins microphone capture
6. User speaks → audio streams to server → AI responds
7. Response audio streams back to client → plays through speakers
8. Cycle continues with full-duplex conversation support

ADVANCED FEATURES:
-----------------
- Automatic audio device detection and configuration
- Thread-safe queue management for playback
- Graceful handling of connection loss
- Playback queue clearing for natural interruptions
- Response counting and statistics logging
- Robust error handling and recovery
- Ctrl+C signal handling for clean shutdown

AUTHOR: Program developed for Azure VoiceLive distributed architecture demo
DATE: 2025
================================================================================
"""
import asyncio
import json
import base64
import argparse
import os
import signal
import queue
from datetime import datetime
import logging
from typing import Optional

import websockets
import sounddevice as sd
import numpy as np


# Set up logging
if not os.path.exists('logs'):
    os.makedirs('logs')

timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

logging.basicConfig(
    filename=f'logs/{timestamp}_websocket_client_mic.log',
    filemode="w",
    format='%(asctime)s:%(name)s:%(levelname)s:%(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)


class MicrophoneStreamingClient:
    """Client that captures microphone audio and streams to Voice Live WebSocket server."""
    
    def __init__(self, server_uri: str):
        self.server_uri = server_uri
        
        # Audio parameters for 24kHz PCM16 mono (matching Voice Live)
        self.sample_rate = 24000
        self.channels = 1
        self.dtype = np.int16
        self.chunk_size = 1200  # 50ms chunks (same as original app)
        
        # WebSocket connection
        self.websocket = None
        
        # Audio streams
        self.input_stream = None
        self.output_stream = None
        
        # Playback queue for received audio
        self.playback_queue: queue.Queue[Optional[bytes]] = queue.Queue()
        
        # Control flags
        self.is_running = False
        self.is_playing = False
        self.loop = None
        
        print(f"Audio config: {self.sample_rate}Hz, {self.channels} channel(s), {self.dtype}")
        logger.info(f"Initialized with {self.sample_rate}Hz, {self.channels}ch")
    
    def audio_callback(self, indata, frames, time_info, status):
        """Callback called by sounddevice for each audio chunk - runs in background thread."""
        if status:
            logger.warning(f"Audio callback status: {status}")
        
        # Convert numpy array to bytes
        audio_bytes = indata.tobytes()
        
        # Send to async queue using run_coroutine_threadsafe
        # This is called from sounddevice's audio thread, so we need to bridge to async
        if self.loop and self.websocket:
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._send_audio_chunk(audio_bytes),
                    self.loop
                )
                # Don't wait for result to avoid blocking audio thread
            except Exception as e:
                logger.error(f"Error in audio callback: {e}")
    
    async def _send_audio_chunk(self, audio_bytes: bytes):
        """Internal method to send audio chunk to server."""
        try:
            message = {
                "type": "audio_chunk",
                "data": base64.b64encode(audio_bytes).decode("utf-8")
            }
            await self.websocket.send(json.dumps(message))
        except Exception as e:
            logger.error(f"Error sending audio chunk: {e}")
    
    def start_playback(self):
        """Initialize audio playback system."""
        if self.output_stream:
            return

        remaining = bytes()
        def _playback_callback(outdata, frames, _time, _status):
            nonlocal remaining
            bytes_needed = frames * 2  # 2 bytes per sample for int16

            out = remaining[:bytes_needed]
            remaining = remaining[bytes_needed:]

            while len(out) < bytes_needed:
                try:
                    audio_data = self.playback_queue.get_nowait()
                except queue.Empty:
                    out = out + bytes(bytes_needed - len(out))
                    continue
                except Exception:
                    logger.exception("Error in audio playback")
                    raise

                if not audio_data:
                    # None indicates end of stream
                    logger.info("End of playback queue.")
                    break

                num_to_take = bytes_needed - len(out)
                out = out + audio_data[:num_to_take]
                remaining = audio_data[num_to_take:]

            # Convert bytes to numpy array
            audio_array = np.frombuffer(out, dtype=self.dtype)
            # Reshape to match output shape
            audio_array = audio_array.reshape(-1, 1)
            outdata[:] = audio_array

        try:
            self.output_stream = sd.OutputStream(
                samplerate=self.sample_rate,
                channels=self.channels,
                dtype=self.dtype,
                blocksize=self.chunk_size,
                callback=_playback_callback
            )
            self.output_stream.start()
            logger.info("Audio playback system ready")
        except Exception:
            logger.exception("Failed to initialize audio playback")
            raise
    
    def clear_playback_queue(self):
        """Clear pending audio from playback queue (for interruptions)."""
        # Drain the queue
        try:
            while True:
                self.playback_queue.get_nowait()
        except queue.Empty:
            pass
        logger.info("Playback queue cleared")
    
    async def receive_audio_worker(self):
        """Worker that receives audio responses from the server."""
        response_count = 0
        total_response_bytes = 0
        
        try:
            while self.is_running:
                try:
                    if self.websocket:
                        message = await self.websocket.recv()
                        
                        try:
                            data = json.loads(message)
                            
                            if data.get("type") == "audio_response":
                                response_count += 1
                                audio_b64 = data.get("data", "")
                                audio_bytes = base64.b64decode(audio_b64)
                                total_response_bytes += len(audio_bytes)
                                
                                if response_count == 1:
                                    print("🔊 Receiving and playing responses from server...")
                                    self.is_playing = True
                                
                                # Queue audio for playback
                                self.playback_queue.put(audio_bytes)
                                
                            elif data.get("type") == "status":
                                status_msg = data.get("message", "")
                                print(f"ℹ️  Server: {status_msg}")
                                
                                # If server indicates user is speaking, clear playback queue
                                if status_msg == "Listening...":
                                    self.clear_playback_queue()
                                    logger.info("User speaking detected - playback interrupted")
                                
                        except json.JSONDecodeError:
                            logger.warning("Received invalid JSON from server")
                            
                except websockets.exceptions.ConnectionClosed:
                    logger.info("Server closed connection")
                    self.is_running = False
                    break
                except Exception as e:
                    logger.error(f"Error receiving: {e}")
                    logger.exception("Full traceback:")
                    break
                    
        except Exception as e:
            logger.error(f"Receive worker error: {e}")
            logger.exception("Full traceback:")
        finally:
            if total_response_bytes > 0:
                print(f"\n🔊 Total responses: {response_count} chunks ({total_response_bytes} bytes)")
            logger.info(f"Receive worker finished: {response_count} responses")
    
    async def start_streaming(self):
        """Connect to server and start streaming microphone audio."""
        try:
            async with websockets.connect(self.server_uri) as websocket:
                self.websocket = websocket
                print(f"✅ Connected to {self.server_uri}")
                logger.info(f"Connected to {self.server_uri}")
                
                # Wait for ready message
                ready_msg = await websocket.recv()
                ready_data = json.loads(ready_msg)
                print(f"Server: {ready_data.get('message', 'Ready')}")
                
                # Store event loop for audio callback (called from audio thread)
                self.loop = asyncio.get_event_loop()
                
                # Start playback system
                self.start_playback()
                
                # Start audio capture
                self.is_running = True
                
                print("\n" + "=" * 60)
                print("🎤 MICROPHONE STREAMING ACTIVE")
                print("Start speaking - the server will process and respond")
                print("Press Ctrl+C to stop")
                print("=" * 60 + "\n")
                
                # Start microphone capture
                self.input_stream = sd.InputStream(
                    samplerate=self.sample_rate,
                    channels=self.channels,
                    dtype=self.dtype,
                    blocksize=self.chunk_size,
                    callback=self.audio_callback,
                )
                self.input_stream.start()
                logger.info("Microphone capture started")
                
                # Start receive worker task
                receive_task = asyncio.create_task(self.receive_audio_worker())
                
                # Wait for receive task (audio callback sends data directly)
                try:
                    await receive_task
                except asyncio.CancelledError:
                    logger.info("Task cancelled")
                    
        except websockets.exceptions.ConnectionClosed:
            print("\n⚠️  Connection closed by server")
            logger.warning("Connection closed by server")
        except Exception as e:
            print(f"\n❌ Error: {e}")
            logger.exception("Error in streaming")
            raise
        finally:
            await self.cleanup()
    
    async def cleanup(self):
        """Clean up resources."""
        self.is_running = False
        
        # Stop microphone
        if self.input_stream:
            self.input_stream.stop()
            self.input_stream.close()
            self.input_stream = None
            logger.info("Microphone stopped")
        
        # Stop playback
        if self.output_stream:
            self.playback_queue.put(None)  # Signal end of stream
            self.output_stream.stop()
            self.output_stream.close()
            self.output_stream = None
            logger.info("Playback stopped")
        
        print("\n👋 Microphone streaming stopped")


def parse_arguments():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="WebSocket Audio Client with Microphone Capture",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    
    parser.add_argument(
        "--server-uri",
        help="WebSocket server URI",
        type=str,
        default="ws://localhost:8765",
    )
    
    parser.add_argument("--verbose", help="Enable verbose logging", action="store_true")
    
    return parser.parse_args()


def main():
    """Main function."""
    args = parse_arguments()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Check audio system
    try:
        devices = sd.query_devices()
        input_devices = [d for d in devices if d['max_input_channels'] > 0]
        
        if not input_devices:
            print("❌ No audio input devices found. Please check your microphone.")
            return
        
        print(f"🎙️  Found {len(input_devices)} input device(s)")
        default_input = sd.query_devices(kind='input')
        print(f"Using: {default_input['name']}")
        
    except Exception as e:
        print(f"❌ Audio system check failed: {e}")
        return
    
    print("🎙️  WebSocket Microphone Streaming Client")
    print("=" * 60)
    
    # Create client
    client = MicrophoneStreamingClient(server_uri=args.server_uri)
    
    # Handle Ctrl+C gracefully
    def signal_handler(sig, frame):
        print("\n\n⚠️  Interrupt received, stopping...")
        raise KeyboardInterrupt()
    
    signal.signal(signal.SIGINT, signal_handler)
    
    try:
        asyncio.run(client.start_streaming())
    except KeyboardInterrupt:
        print("👋 Client stopped by user")
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        logger.exception("Fatal error")


if __name__ == "__main__":
    main()
