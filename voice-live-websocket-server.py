"""
================================================================================
WEBSOCKET SERVER FOR AZURE VOICELIVE WITH FUNCTION CALLING AND COSMOS DB
================================================================================

OVERVIEW:
--------
This program implements a WebSocket server that acts as a bridge between remote 
audio clients and Azure VoiceLive SDK. It receives real-time audio streams from 
clients (like websocket-audio-client-microphone.py), processes them through Azure 
VoiceLive for AI-powered voice conversations, executes function calls (including 
Cosmos DB queries), and streams synthesized audio responses back to clients.

This server is the backend processing component that works in tandem with the 
websocket-audio-client-microphone.py client to create a distributed voice assistant 
architecture, separating audio I/O (client-side) from AI processing (server-side).

SERVER-CLIENT RELATIONSHIP:
--------------------------
This server (voice-live-websocket-server.py) and the client 
(websocket-audio-client-microphone.py) form a distributed voice assistant system:

SERVER RESPONSIBILITIES (This Program):
- Host WebSocket server listening for client connections
- Accept bidirectional audio streaming from clients
- Forward client audio to Azure VoiceLive SDK for processing
- Manage VoiceLive session configuration and lifecycle
- Handle Voice Activity Detection (VAD) for turn management
- Detect and execute function calls from AI agent
- Query Cosmos DB for billing/invoice information
- Stream synthesized audio responses back to clients
- Send status updates to clients (Listening, Processing, Ready)
- Process transcriptions and manage conversation state
- Coordinate barge-in/interruption handling

CLIENT RESPONSIBILITIES (websocket-audio-client-microphone.py):
- Capture audio from local microphone
- Stream audio chunks to this server via WebSocket
- Receive and play audio responses from this server
- Handle local audio device management
- Clear playback queue when user interrupts
- Provide user interface and status feedback

COMMUNICATION PROTOCOL:
----------------------
The server and client communicate via JSON messages over WebSocket:

CLIENT → SERVER Messages:
1. audio_chunk:
   {
     "type": "audio_chunk",
     "data": "<base64-encoded PCM16 audio>"
   }
   - Continuous stream of 50ms audio chunks from client microphone
   - Server forwards to VoiceLive input_audio_buffer

2. end_of_stream (optional):
   {
     "type": "end_of_stream"
   }
   - Signals end of audio input stream
   - Triggers input_audio_buffer.commit() in VoiceLive

SERVER → CLIENT Messages:
1. ready:
   {
     "type": "ready",
     "message": "Voice Live server ready"
   }
   - Initial handshake upon client connection

2. audio_response:
   {
     "type": "audio_response",
     "data": "<base64-encoded PCM16 audio>",
     "format": "pcm16",
     "sample_rate": 24000,
     "channels": 1
   }
   - AI-generated voice response chunks from VoiceLive
   - Sent continuously as RESPONSE_AUDIO_DELTA events arrive

3. status:
   {
     "type": "status",
     "message": "Listening..." | "Processing..." | "Ready"
   }
   - "Listening...": User started speaking (triggers client to clear playback)
   - "Processing...": User stopped speaking, AI is thinking
   - "Ready": Response complete, ready for next input

SYSTEM ARCHITECTURE:
-------------------
The server uses an async architecture with multiple concurrent tasks:

1. MAIN ASYNC LOOP:
   - Manages WebSocket server lifecycle
   - Accepts client connections
   - Coordinates VoiceLive connection and event processing

2. VOICELIVE CONNECTION LAYER:
   - Maintains persistent connection to Azure VoiceLive SDK
   - Configured with session parameters (model, voice, VAD, tools)
   - Processes real-time events from VoiceLive

3. WEBSOCKET CONNECTION HANDLER:
   - handle_websocket_client() coroutine per client
   - Receives audio chunks from client
   - Forwards to VoiceLive input_audio_buffer
   - Manages client lifecycle and disconnection

4. AUDIO PROCESSOR:
   - AudioProcessor class manages audio queuing
   - Receives audio deltas from VoiceLive events
   - Queues audio with sequence numbers for proper ordering
   - send_playback_audio() task streams audio to client
   - Handles skip/cancellation via sequence number management

5. EVENT PROCESSOR:
   - _process_events() async loop
   - Handles VoiceLive events: transcriptions, responses, functions
   - Triggers function execution when needed
   - Coordinates state management

6. FUNCTION EXECUTION LAYER:
   - Detects CONVERSATION_ITEM_CREATED with ItemType.FUNCTION_CALL
   - Executes registered functions (get_billing_info)
   - Returns results to VoiceLive conversation
   - Triggers new response generation with function data

AUDIO AND DATA FLOW:
-------------------
INCOMING AUDIO PATH (Client → VoiceLive):
1. Client captures microphone audio → sends audio_chunk message
2. Server receives JSON message → base64 decodes audio
3. send_audio_to_voicelive() → VoiceLive input_audio_buffer.append()
4. VoiceLive VAD detects speech start/end
5. VoiceLive transcribes with Whisper-1
6. AI agent processes transcription

OUTGOING AUDIO PATH (VoiceLive → Client):
1. VoiceLive generates response → RESPONSE_AUDIO_DELTA events
2. _handle_event() receives delta → queue_audio(event.delta)
3. AudioProcessor queues with sequence number
4. send_playback_audio() task retrieves from queue
5. Base64 encodes → sends audio_response message to client
6. Client decodes and plays through speakers

FUNCTION CALLING FLOW:
---------------------
1. AI determines function call needed → CONVERSATION_ITEM_CREATED event
2. ItemType.FUNCTION_CALL detected → store pending function call
3. RESPONSE_FUNCTION_CALL_ARGUMENTS_DONE → receive arguments
4. RESPONSE_DONE event → execute function
5. get_billing_info() queries Cosmos DB
6. Create FunctionCallOutputItem with results
7. conversation.item.create() adds result to conversation
8. response.create() triggers new AI response with data
9. AI synthesizes natural language response with billing info
10. Response audio streams back to client

VOICE ACTIVITY DETECTION (VAD):
-------------------------------
Server-side VAD manages turn-taking:

Configuration:
- Threshold: 0.5 (sensitivity to voice detection)
- Prefix padding: 300ms (capture before speech detected)
- Silence duration: 700ms (silence to consider speech ended)

Events:
1. INPUT_AUDIO_BUFFER_SPEECH_STARTED:
   - User started speaking
   - Skip pending audio (clear queue)
   - Send "Listening..." status to client
   - Cancel active response if barge-in detected

2. INPUT_AUDIO_BUFFER_SPEECH_STOPPED:
   - User stopped speaking (700ms silence detected)
   - Send "Processing..." status to client
   - VoiceLive processes complete utterance

INTERRUPTION HANDLING (BARGE-IN):
---------------------------------
When user speaks while AI is responding:
1. VAD detects speech → INPUT_AUDIO_BUFFER_SPEECH_STARTED
2. Server skips pending audio (ap.skip_pending_audio())
3. Sends "Listening..." status to client
4. Client receives status → clears playback queue
5. Server cancels VoiceLive response (conn.response.cancel())
6. New user speech is processed
7. New conversation turn begins

COSMOS DB INTEGRATION:
---------------------
Function: get_billing_info
- Queries Cosmos DB for invoice data
- Cross-partition query enabled
- Returns formatted invoice information:
  * invoice_date
  * titular_name
  * titular_dni
  * titular_address
  * content
- Integrated into conversation flow via function calling

COMPONENTS:
----------
1. AudioProcessor:
   - Manages audio queuing with sequence numbers
   - set_websocket_client(): Links to client connection
   - send_audio_to_voicelive(): Forwards client audio to VoiceLive
   - queue_audio(): Queues response audio for transmission
   - skip_pending_audio(): Implements barge-in cancellation
   - send_playback_audio(): Async task streaming audio to client

2. VoiceLiveWebSocketServer:
   - Main server orchestrator
   - handle_websocket_client(): Per-client connection handler
   - start(): Initialize VoiceLive and WebSocket server
   - _setup_session(): Configure VoiceLive with tools
   - _process_events(): Process VoiceLive events
   - _handle_event(): Route events to appropriate handlers
   - _execute_function_call(): Execute and integrate function results
   - get_billing_info(): Cosmos DB query function

MAIN EVENTS PROCESSED:
---------------------
- SESSION_UPDATED: VoiceLive session ready
- INPUT_AUDIO_BUFFER_SPEECH_STARTED: User speaking (VAD)
- INPUT_AUDIO_BUFFER_SPEECH_STOPPED: User finished (VAD)
- RESPONSE_CREATED: AI response generation started
- RESPONSE_AUDIO_DELTA: Audio chunk of response
- RESPONSE_AUDIO_DONE: Audio response complete
- RESPONSE_DONE: Full response complete (trigger function execution)
- CONVERSATION_ITEM_CREATED: New item (detect function calls)
- RESPONSE_FUNCTION_CALL_ARGUMENTS_DONE: Function arguments ready
- ERROR: VoiceLive errors

SESSION CONFIGURATION:
---------------------
- Model: gpt-realtime (or configured model)
- Voice: Azure Neural Voice (e.g., en-US-Ava:DragonHDLatestNeural)
- Modalities: TEXT and AUDIO
- Audio Input: PCM16, 24kHz, mono
- Audio Output: PCM16, 24kHz, mono
- Turn Detection: Server-side VAD
- Echo Cancellation: Enabled
- Noise Reduction: Azure Deep Noise Suppression
- Transcription: Whisper-1 model
- Tools: Function calling (AUTO mode)
- System Instructions: Loaded from system_prompt.txt

LOGGING SYSTEM:
--------------
- Log file: logs/{timestamp}_voicelive_websocket_server.log
- Logs VoiceLive events, function calls, Cosmos DB queries
- Client connection/disconnection events
- Audio transmission statistics
- Error tracking and debugging

NETWORK CONFIGURATION:
---------------------
Default Settings:
- Protocol: WebSocket (ws://)
- Host: localhost (configurable)
- Port: 8765 (configurable)
- Multiple concurrent client connections supported

REQUIREMENTS:
------------
- Python 3.8+
- Packages:
  * azure-ai-voicelive
  * azure-cosmos
  * websockets
  * numpy
  * python-dotenv
- Azure VoiceLive credentials (API key or token credential)
- Cosmos DB account (optional, for function calling)
- Environment variables:
  * AZURE_VOICE_LIVE_ENDPOINT
  * AZURE_VOICE_LIVE_API_KEY (or use token credential)
  * AZURE_VOICE_LIVE_MODEL
  * AZURE_VOICE_LIVE_VOICE
  * COSMOS_ENDPOINT (optional)
  * COSMOS_KEY (optional)
  * COSMOS_DATABASE_NAME (optional)
  * COSMOS_CONTAINER_NAME (optional)
  * WEBSOCKET_HOST (optional)
  * WEBSOCKET_PORT (optional)

DEPLOYMENT SCENARIOS:
--------------------
1. LOCAL DEVELOPMENT:
   - Server and client on same machine
   - localhost:8765 connection
   - Useful for testing and debugging

2. REMOTE DEPLOYMENT:
   - Server on cloud/powerful machine with GPU
   - Client on user's local machine
   - Distributed processing architecture
   - Scalable for multiple concurrent users

3. PRODUCTION:
   - Server behind load balancer
   - Multiple server instances for scalability
   - Centralized Cosmos DB for shared data
   - Secure WebSocket connections (wss://)

ADVANCED FEATURES:
-----------------
- Proactive AI greeting on session start
- Automatic turn management with VAD
- Dynamic function calling based on conversation
- Cosmos DB integration for real-time data access
- Barge-in support with sequence-based cancellation
- Multi-client support with per-client audio streams
- Robust error handling and recovery
- Status notifications to clients
- Audio queue management with sequence numbers
- Graceful shutdown and cleanup

USE CASES:
---------
- Customer service: Remote voice interface to billing systems
- Call center: Distributed AI assistant architecture
- IoT devices: Lightweight client, powerful server processing
- Enterprise: Centralized AI with multiple access points
- Testing: Separate audio I/O from AI logic for debugging

WORKFLOW:
--------
1. Start server: python voice-live-websocket-server.py
2. Server connects to Azure VoiceLive
3. WebSocket server listens on configured port
4. Client connects: python websocket-audio-client-microphone.py
5. Server sends ready handshake
6. Client streams microphone audio → Server → VoiceLive
7. VoiceLive processes → generates response → Server → Client
8. Function calls executed as needed (e.g., Cosmos DB queries)
9. Bidirectional conversation continues
10. Client disconnects → Server continues serving other clients

AUTHOR: Program developed for Azure VoiceLive distributed architecture demo
DATE: 2025
================================================================================
"""
from __future__ import annotations
import os
import sys
import argparse
import asyncio
import json
import base64
from datetime import datetime
import logging
import queue
from typing import Union, Optional, Dict, Any, Mapping, Callable, TYPE_CHECKING

from azure.core.credentials import AzureKeyCredential
from azure.core.credentials_async import AsyncTokenCredential
from azure.identity.aio import AzureCliCredential

from azure.ai.voicelive.aio import connect
from azure.ai.voicelive.models import (
    AudioEchoCancellation,
    AudioNoiseReduction,
    AzureStandardVoice,
    InputAudioFormat,
    ItemType,
    Modality,
    OutputAudioFormat,
    RequestSession,
    ServerEventType,
    ServerVad,
    FunctionTool,
    FunctionCallOutputItem,
    ToolChoiceLiteral,
    AudioInputTranscriptionOptions,
    Tool,
)
from dotenv import load_dotenv
import numpy as np

from azure.cosmos import CosmosClient

import websockets
from websockets.asyncio.server import serve, ServerConnection

if TYPE_CHECKING:
    from azure.ai.voicelive.aio import VoiceLiveConnection

## Change to the directory where this script is located
os.chdir(os.path.dirname(os.path.abspath(__file__)))

# Environment variable loading
load_dotenv('./.env', override=True)

# Set up logging
if not os.path.exists('logs'):
    os.makedirs('logs')

timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

logging.basicConfig(
    filename=f'logs/{timestamp}_voicelive_websocket_server.log',
    filemode="w",
    format='%(asctime)s:%(name)s:%(levelname)s:%(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)


class AudioProcessor:
    """
    Handles audio processing for the WebSocket-based voice assistant.
    Receives audio from WebSocket client and manages playback output.
    """
    
    class AudioPlaybackPacket:
        """Represents a packet that can be sent to the audio playback queue."""
        def __init__(self, seq_num: int, data: Optional[bytes]):
            self.seq_num = seq_num
            self.data = data
    
    def __init__(self, connection):
        self.connection = connection
        self.loop = asyncio.get_event_loop()

        # Audio configuration - PCM16, 24kHz, mono
        self.dtype = np.int16
        self.channels = 1
        self.rate = 24000
        
        # Playback queue with sequence numbers for proper cancellation
        self.playback_queue: queue.Queue[AudioProcessor.AudioPlaybackPacket] = queue.Queue()
        self.playback_base = 0
        self.next_seq_num = 0
        
        # WebSocket client connection
        self.websocket_client: Optional[ServerConnection] = None

        logger.info("AudioProcessor initialized for WebSocket streaming")

    def set_websocket_client(self, websocket: ServerConnection):
        """Set the WebSocket client connection for sending audio responses."""
        self.websocket_client = websocket
        logger.info("WebSocket client connected")

    async def send_audio_to_voicelive(self, audio_bytes: bytes):
        """Send received audio to Voice Live for processing."""
        try:
            audio_base64 = base64.b64encode(audio_bytes).decode("utf-8")
            await self.connection.input_audio_buffer.append(audio=audio_base64)
            logger.debug(f"Sent {len(audio_bytes)} bytes to Voice Live")
        except Exception as e:
            logger.error(f"Error sending audio to Voice Live: {e}")
    
    def _get_and_increase_seq_num(self):
        """Get current sequence number and increment for next packet."""
        seq = self.next_seq_num
        self.next_seq_num += 1
        return seq

    def queue_audio(self, audio_data: Optional[bytes]) -> None:
        """Queue audio data for playback/sending back to client."""
        self.playback_queue.put(
            AudioProcessor.AudioPlaybackPacket(
                seq_num=self._get_and_increase_seq_num(),
                data=audio_data))
    
    def skip_pending_audio(self):
        """Skip current audio in playback queue (for barge-in/cancellation)."""
        self.playback_base = self._get_and_increase_seq_num()
        logger.debug(f"Skipping audio, new base: {self.playback_base}")

    async def send_playback_audio(self):
        """Send queued audio responses back to the WebSocket client."""
        while True:
            try:
                # Get packet from queue (blocking operation in thread-safe manner)
                packet = await asyncio.get_event_loop().run_in_executor(
                    None, self.playback_queue.get
                )
                
                if not packet or not packet.data:
                    # End of stream signal
                    logger.info("End of playback stream")
                    break
                
                # Check if this packet should be skipped
                if packet.seq_num < self.playback_base:
                    logger.debug(f"Skipping packet {packet.seq_num} (base: {self.playback_base})")
                    continue
                
                if self.websocket_client:
                    # Send audio response back to client
                    message = {
                        "type": "audio_response",
                        "data": base64.b64encode(packet.data).decode("utf-8"),
                        "format": "pcm16",
                        "sample_rate": 24000,
                        "channels": 1
                    }
                    try:
                        await self.websocket_client.send(json.dumps(message))
                        logger.debug(f"Sent {len(packet.data)} bytes back to client (seq: {packet.seq_num})")
                    except Exception as e:
                        logger.error(f"Error sending audio to client: {e}")
                        break
                    
            except Exception as e:
                logger.error(f"Error sending playback audio: {e}")
                break

    def shutdown(self):
        """Clean up audio resources."""
        # Signal end of playback
        self.skip_pending_audio()
        self.queue_audio(None)
        logger.info("Audio processor shutting down")


class VoiceLiveWebSocketServer:
    """WebSocket server that integrates with Voice Live for audio processing."""

    def __init__(
        self,
        endpoint: str,
        credential: Union[AzureKeyCredential, AsyncTokenCredential],
        model: str,
        voice: str,
        instructions: str,
        cosmos_container=None,
        cosmos_database_name: str = "",
        cosmos_container_name: str = "",
        websocket_host: str = "localhost",
        websocket_port: int = 8765,
    ):
        self.endpoint = endpoint
        self.credential = credential
        self.model = model
        self.voice = voice
        self.instructions = instructions
        self.websocket_host = websocket_host
        self.websocket_port = websocket_port
        
        self.connection: Optional["VoiceLiveConnection"] = None
        self.audio_processor: Optional[AudioProcessor] = None
        self.session_ready = False
        self.conversation_started = False
        self._active_response = False
        self._response_api_done = False
        self._pending_function_call: Optional[Dict[str, Any]] = None
        
        # Cosmos DB configuration
        self.cosmos_container = cosmos_container
        self.cosmos_database_name = cosmos_database_name
        self.cosmos_container_name = cosmos_container_name

        # Available functions
        self.available_functions: Dict[str, Callable[[Union[str, Mapping[str, Any]]], Mapping[str, Any]]] = {
            "get_billing_info": self.get_billing_info,
        }

    async def handle_websocket_client(self, websocket: ServerConnection):
        """Handle incoming WebSocket client connections."""
        logger.info(f"Client connected from {websocket.remote_address}")
        
        try:
            # Set the WebSocket client in audio processor
            if self.audio_processor:
                self.audio_processor.set_websocket_client(websocket)
            
            # Send ready message
            await websocket.send(json.dumps({"type": "ready", "message": "Voice Live server ready"}))
            
            # Start playback sender task
            playback_task = None
            if self.audio_processor:
                playback_task = asyncio.create_task(self.audio_processor.send_playback_audio())
            
            # Handle incoming messages
            async for message in websocket:
                try:
                    data = json.loads(message)
                    
                    if data.get("type") == "audio_chunk":
                        # Receive audio chunk from client
                        audio_b64 = data.get("data", "")
                        audio_bytes = base64.b64decode(audio_b64)
                        
                        # Send to Voice Live
                        if self.audio_processor:
                            await self.audio_processor.send_audio_to_voicelive(audio_bytes)
                    
                    elif data.get("type") == "end_of_stream":
                        logger.info("Client signaled end of audio stream")
                        # Commit the audio buffer to trigger processing
                        if self.connection:
                            try:
                                await self.connection.input_audio_buffer.commit()
                                logger.info("Audio buffer committed for processing")
                            except Exception as e:
                                logger.error(f"Error committing audio buffer: {e}")
                        
                except json.JSONDecodeError:
                    logger.warning("Received invalid JSON from client")
                except Exception as e:
                    logger.error(f"Error processing client message: {e}")
                    
        except websockets.exceptions.ConnectionClosed:
            logger.info("Client disconnected")
        finally:
            if playback_task:
                playback_task.cancel()
                try:
                    await playback_task
                except asyncio.CancelledError:
                    pass

    async def start(self):
        """Start the WebSocket server and Voice Live connection."""
        try:
            logger.info("Connecting to Voice Live API with model %s", self.model)

            # Connect to Voice Live WebSocket API
            async with connect(
                endpoint=self.endpoint,
                credential=self.credential,
                model=self.model,
            ) as connection:
                self.connection = connection

                # Initialize audio processor
                self.audio_processor = AudioProcessor(connection)

                # Configure session for voice conversation
                await self._setup_session()

                print("\n" + "=" * 60)
                print("🎤 VOICE LIVE WEBSOCKET SERVER READY")
                print(f"Listening on ws://{self.websocket_host}:{self.websocket_port}")
                print("Ready for real-time microphone streaming")
                print("Voice Activity Detection (VAD) enabled")
                print("Press Ctrl+C to exit")
                print("=" * 60 + "\n")

                # Start WebSocket server
                async with serve(
                    self.handle_websocket_client,
                    self.websocket_host,
                    self.websocket_port
                ):
                    # Process Voice Live events
                    await self._process_events()
                    
        except Exception as e:
            logger.exception("Error in server start")
            raise
        finally:
            if self.audio_processor:
                self.audio_processor.shutdown()

    async def _setup_session(self):
        """Configure the Voice Live session for audio conversation with function tools."""
        logger.info("Setting up voice conversation session with function tools...")

        # Create voice configuration
        voice_config: Union[AzureStandardVoice, str]
        if self.voice.startswith("en-US-") or self.voice.startswith("en-CA-") or "-" in self.voice:
            voice_config = AzureStandardVoice(name=self.voice)
        else:
            voice_config = self.voice

        # Create turn detection configuration for real-time microphone input
        turn_detection_config = ServerVad(
            threshold=0.5,
            prefix_padding_ms=300,
            silence_duration_ms=700)  # 700ms silence to detect end of utterance

        # Define function tools
        function_tools: list[Tool] = [
            FunctionTool(
                name="get_billing_info",
                description="Get billing information and invoices for a customer account. Use this when the user asks about invoices, bills, billing history, or payment information.",
                parameters={
                    "type": "object",
                    "properties": {
                        "account_id": {
                            "type": "string",
                            "description": "The customer account ID or identifier (optional)",
                        }
                    },
                    "required": [],
                },
            ),
        ]

        # Create session configuration with function tools
        session_config = RequestSession(
            modalities=[Modality.TEXT, Modality.AUDIO],
            instructions=self.instructions,
            voice=voice_config,
            input_audio_format=InputAudioFormat.PCM16,
            output_audio_format=OutputAudioFormat.PCM16,
            turn_detection=turn_detection_config,
            input_audio_echo_cancellation=AudioEchoCancellation(),
            input_audio_noise_reduction=AudioNoiseReduction(type="azure_deep_noise_suppression"),
            tools=function_tools,
            tool_choice=ToolChoiceLiteral.AUTO,
            input_audio_transcription=AudioInputTranscriptionOptions(model="whisper-1"),
        )

        conn = self.connection
        assert conn is not None
        await conn.session.update(session=session_config)

        logger.info("Session configuration with function tools sent")

    async def _process_events(self):
        """Process events from the Voice Live connection."""
        try:
            conn = self.connection
            assert conn is not None
            async for event in conn:
                await self._handle_event(event)
        except Exception:
            logger.exception("Error processing events")
            raise

    async def _handle_event(self, event):
        """Handle different types of events from Voice Live."""
        logger.debug("Received event: %s", event.type)
        ap = self.audio_processor
        conn = self.connection
        assert ap is not None
        assert conn is not None

        if event.type == ServerEventType.SESSION_UPDATED:
            logger.info("Session ready: %s", event.session.id)
            self.session_ready = True

            # Proactive greeting
            if not self.conversation_started:
                self.conversation_started = True
                logger.info("Sending proactive greeting request")
                try:
                    await conn.response.create()
                except Exception:
                    logger.exception("Failed to send proactive greeting request")

        elif event.type == ServerEventType.INPUT_AUDIO_BUFFER_SPEECH_STARTED:
            logger.info("User started speaking - stopping playback")
            print("🎤 Listening...")
            
            # Skip pending audio in queue
            ap.skip_pending_audio()
            
            # Notify client
            if ap.websocket_client:
                try:
                    status_msg = {"type": "status", "message": "Listening..."}
                    await ap.websocket_client.send(json.dumps(status_msg))
                except Exception as e:
                    logger.debug(f"Could not send status to client: {e}")

            # Cancel active response if barge-in detected
            if self._active_response and not self._response_api_done:
                try:
                    await conn.response.cancel()
                    logger.debug("Cancelled in-progress response due to barge-in")
                except Exception as e:
                    if "no active response" in str(e).lower():
                        logger.debug("Cancel ignored - response already completed")
                    else:
                        logger.warning("Cancel failed: %s", e)

        elif event.type == ServerEventType.INPUT_AUDIO_BUFFER_SPEECH_STOPPED:
            logger.info("User stopped speaking")
            print("🤔 Processing response...")
            # Notify client
            if ap.websocket_client:
                try:
                    status_msg = {"type": "status", "message": "Processing..."}
                    await ap.websocket_client.send(json.dumps(status_msg))
                except Exception as e:
                    logger.debug(f"Could not send status to client: {e}")

        elif event.type == ServerEventType.RESPONSE_CREATED:
            logger.info("Assistant response created")
            self._active_response = True
            self._response_api_done = False

        elif event.type == ServerEventType.RESPONSE_AUDIO_DELTA:
            logger.debug("Received audio delta")
            ap.queue_audio(event.delta)

        elif event.type == ServerEventType.RESPONSE_AUDIO_DONE:
            logger.info("Assistant finished speaking")
            print("✅ Response sent - Ready for next input")
            # Notify client
            if ap.websocket_client:
                try:
                    status_msg = {"type": "status", "message": "Ready"}
                    await ap.websocket_client.send(json.dumps(status_msg))
                except Exception as e:
                    logger.debug(f"Could not send status to client: {e}")

        elif event.type == ServerEventType.RESPONSE_DONE:
            logger.info("Response complete")
            self._active_response = False
            self._response_api_done = True

            # Execute pending function call if arguments are ready
            if self._pending_function_call and "arguments" in self._pending_function_call:
                await self._execute_function_call(self._pending_function_call)
                self._pending_function_call = None

        elif event.type == ServerEventType.ERROR:
            msg = event.error.message
            if "Cancellation failed: no active response" in msg:
                logger.debug("Benign cancellation error: %s", msg)
            else:
                logger.error("Voice Live error: %s", msg)
                print(f"Error: {msg}")

        elif event.type == ServerEventType.CONVERSATION_ITEM_CREATED:
            logger.debug("Conversation item created: %s", event.item.id)

            if event.item.type == ItemType.FUNCTION_CALL:
                function_call_item = event.item
                self._pending_function_call = {
                    "name": function_call_item.name,
                    "call_id": function_call_item.call_id,
                    "previous_item_id": function_call_item.id
                }
                print(f"🔧 Calling function: {function_call_item.name}")
                logger.info(f"Function call detected: {function_call_item.name}")

        elif event.type == ServerEventType.RESPONSE_FUNCTION_CALL_ARGUMENTS_DONE:
            if self._pending_function_call and event.call_id == self._pending_function_call["call_id"]:
                logger.info(f"Function arguments received: {event.arguments}")
                self._pending_function_call["arguments"] = event.arguments

    async def _execute_function_call(self, function_call_info):
        """Execute a function call and send the result back to the conversation."""
        conn = self.connection
        assert conn is not None
        
        function_name = function_call_info["name"]
        call_id = function_call_info["call_id"]
        previous_item_id = function_call_info["previous_item_id"]
        arguments = function_call_info["arguments"]

        try:
            if function_name in self.available_functions:
                logger.info(f"Executing function: {function_name}")
                result = self.available_functions[function_name](arguments)

                function_output = FunctionCallOutputItem(call_id=call_id, output=json.dumps(result))

                # Send result back to conversation
                await conn.conversation.item.create(previous_item_id=previous_item_id, item=function_output)
                logger.info(f"Function result sent: {result}")
                print(f"✅ Function {function_name} completed")

                # Request new response to process the function result
                await conn.response.create()
                logger.info("Requested new response with function result")

            else:
                logger.error(f"Unknown function: {function_name}")

        except Exception as e:
            logger.error(f"Error executing function {function_name}: {e}")

    def get_billing_info(self, arguments: Dict[str, Any]) -> Dict[str, Any]:
        """Get billing information from Cosmos DB."""
        if isinstance(arguments, str):
            try:
                args = json.loads(arguments)
            except json.JSONDecodeError:
                logger.error(f"Failed to parse arguments: {arguments}")
                return {"error": "Invalid arguments"}
        else:
            args = arguments if isinstance(arguments, dict) else {}
            
        try:
            account_id = args.get("account_id")

            print(f"Function get_billing_info - Connected to CosmosDB '{self.cosmos_database_name}' container: '{self.cosmos_container_name}', account_id: {account_id}")
            
            # Query invoices from Cosmos DB
            query = "SELECT * FROM c"
            
            items = list(self.cosmos_container.query_items(
                query=query,
                enable_cross_partition_query=True
            ))
            
            # Format results
            invoices = []
            for item in items:
                invoices.append({
                    "invoice_date": item.get("InvoiceDate"),
                    "titular_name": item.get("TitularName"),
                    "titular_dni": item.get("TitularDNI"),
                    "titular_address": item.get("TitularAddress"),
                    "content": item.get("Content")
                })
            
            print(f"\nINVOICES: {len(invoices)} found\n")
            
            return {
                "account_id": account_id,
                "invoices": invoices,
                "total_invoices": len(invoices),
                "status": "success"
            }
        except Exception as e:
            logger.error(f"Error retrieving billing info from CosmosDB: {str(e)}", exc_info=True)
            return {
                "account_id": args.get("account_id"),
                "error": f"Failed to retrieve billing information: {str(e)}",
                "status": "error"
            }


def parse_arguments():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="WebSocket Server for Voice Live Integration with Function Calling",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "--api-key",
        help="Azure Voice Live API key",
        type=str,
        default=os.environ.get("AZURE_VOICE_LIVE_API_KEY"),
    )

    parser.add_argument(
        "--endpoint",
        help="Azure Voice Live endpoint",
        type=str,
        default=os.environ.get("AZURE_VOICE_LIVE_ENDPOINT", "https://your-resource-name.services.ai.azure.com/"),
    )

    parser.add_argument(
        "--model",
        help="Voice Live model to use",
        type=str,
        default=os.environ.get("AZURE_VOICE_LIVE_MODEL", "gpt-realtime"),
    )

    parser.add_argument(
        "--voice",
        help="Voice to use for the assistant",
        type=str,
        default=os.environ.get("AZURE_VOICE_LIVE_VOICE", "en-US-Ava:DragonHDLatestNeural"),
    )

    # Load default instructions from file
    default_instructions = "You are a helpful AI assistant with access to functions."
    try:
        with open("system_prompt.txt", "r", encoding="utf-8") as f:
            default_instructions = f.read()
    except FileNotFoundError:
        logger.warning("system_prompt.txt not found, using default instructions")
    
    parser.add_argument(
        "--instructions",
        help="System instructions for the AI assistant",
        type=str,
        default=os.environ.get(
            "AZURE_VOICE_LIVE_FUNCTION_CALLING_INSTRUCTIONS",
            default_instructions,
        ),
    )

    parser.add_argument(
        "--cosmos-endpoint",
        help="Cosmos DB endpoint",
        type=str,
        default=os.environ.get("COSMOS_ENDPOINT", ""),
    )

    parser.add_argument(
        "--cosmos-key",
        help="Cosmos DB key",
        type=str,
        default=os.environ.get("COSMOS_KEY", ""),
    )

    parser.add_argument(
        "--cosmos-database-name",
        help="Cosmos DB database name",
        type=str,
        default=os.environ.get("COSMOS_DATABASE_NAME", ""),
    )

    parser.add_argument(
        "--cosmos-container-name",
        help="Cosmos DB container name",
        type=str,
        default=os.environ.get("COSMOS_CONTAINER_NAME", ""),
    )

    parser.add_argument(
        "--websocket-host",
        help="WebSocket server host",
        type=str,
        default=os.environ.get("WEBSOCKET_HOST", "localhost"),
    )

    parser.add_argument(
        "--websocket-port",
        help="WebSocket server port",
        type=int,
        default=int(os.environ.get("WEBSOCKET_PORT", "8765")),
    )

    parser.add_argument(
        "--use-token-credential",
        help="Use Azure token credential instead of API key",
        action="store_true",
        default=False
    )

    parser.add_argument("--verbose", help="Enable verbose logging", action="store_true")

    return parser.parse_args()


def main():
    """Main function."""
    args = parse_arguments()

    # Set logging level
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Validate credentials
    if not args.api_key and not args.use_token_credential:
        print("❌ Error: No authentication provided")
        print("Please provide an API key using --api-key or set AZURE_VOICE_LIVE_API_KEY environment variable,")
        print("or use --use-token-credential for Azure authentication.")
        sys.exit(1)

    # Create client with appropriate credential
    credential: Union[AzureKeyCredential, AsyncTokenCredential]
    if args.use_token_credential:
        credential = AzureCliCredential()
        logger.info("Using Azure token credential")
    else:
        credential = AzureKeyCredential(args.api_key)
        logger.info("Using API key credential")

    # Cosmos DB client setup
    cosmos_container = None
    cosmos_database_name = ""
    cosmos_container_name = ""
    
    if args.cosmos_endpoint and args.cosmos_key and args.cosmos_database_name and args.cosmos_container_name:
        cosmos_client = CosmosClient(args.cosmos_endpoint, args.cosmos_key)
        database = cosmos_client.get_database_client(args.cosmos_database_name)
        cosmos_container = database.get_container_client(args.cosmos_container_name)
        cosmos_database_name = args.cosmos_database_name
        cosmos_container_name = args.cosmos_container_name
        logger.info("Connected to Cosmos DB container: %s", args.cosmos_container_name)

    # Create and start WebSocket server
    server = VoiceLiveWebSocketServer(
        endpoint=args.endpoint,
        credential=credential,
        model=args.model,
        voice=args.voice,
        instructions=args.instructions,
        cosmos_container=cosmos_container,
        cosmos_database_name=cosmos_database_name,
        cosmos_container_name=cosmos_container_name,
        websocket_host=args.websocket_host,
        websocket_port=args.websocket_port,
    )

    try:
        asyncio.run(server.start())
    except KeyboardInterrupt:
        print("\n👋 WebSocket server shut down. Goodbye!")
    except Exception as e:
        logger.exception("Fatal error")
        print(f"Fatal Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    print("🎙️  Voice Live WebSocket Server with Function Calling")
    print("=" * 65)
    main()
