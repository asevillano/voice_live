# Voice Live Demo
This  Demo of Azure Voice Live API with several options:
1) voice-live.py just to speak with the model.
2) voice-live-function-calling.py adding function calling samples to generate the answers,
3) voice-live-agents.py calling a Foundry agent to generate the answers.
4) websocket-audio-client-microphone.py + voice-live-websocket-server.py a client/server sample.

## Prerequisites
+ An Azure subscription, with [access to Azure OpenAI](https://aka.ms/oai/access).
+ An instance of Azure Voice Live Service.
+ (Optional) A CosmosDB service with api key authentication for for voice-live-function-calling-cosmos.
+ (Optional) An Azure AI Foundry service with an agent for answering, for voice-live-agents.py.

I used Python 3.14.0, [Visual Studio Code with the Python extension](https://code.visualstudio.com/docs/python/python-tutorial).

## Set up a Python virtual environment in Visual Studio Code

1. Open the Command Palette (Ctrl+Shift+P).
2. Search for **Python: Create Environment**.
3. Select **venv**.
4. Select a Python interpreter. Choose 3.14 or later.
5. Select requirements.txt to install dependencies

It can take a minute to set up. If you run into problems, see [Python environments in VS Code](https://code.visualstudio.com/docs/python/environments).


## Environment Configuration

Create a `.env` file in the root directory of your project with the following content. You can use the provided [`.env-sample`](.env-sample) as a template:

**Azure Voice Live configuration variables**
```
AZURE_VOICE_LIVE_ENDPOINT=<YOUR-VOICE-LIVE-ENDPOINT>
AZURE_VOICE_LIVE_API_KEY=<YOUR-VOICE-LIVE-API-KEY>
VOICE_LIVE_MODEL=<YOUR-VOICE-LIVE-MODEL, e.g. gpt-realtime>
AZURE_VOICE_LIVE_API_VERSION=2025-10-01
AZURE_VOICE_LIVE_VOICE=<YOUR-VOICE-LICE-VOICE, e.g. es-ES-Ximena:DragonHDLatestNeural, en-US-Ava:DragonHDLatestNeural>
```

**INSTRUCTIONS FOR voice-live.py (BASIC) and for voice-live-function-calling.py**
```
AZURE_VOICE_LIVE_BASIC_INSTRUCTIONS="You are a helpful AI assistant. Respond naturally and conversationally. Keep your responses concise but engaging."

AZURE_VOICE_LIVE_FUNCTION_CALLING_INSTRUCTIONS="You are a helpful AI assistant with access to functions. Use the functions when appropriate to provide accurate, real-time information. If you are asked about the weather, please respond with 'I will get the weather for you. Please wait a moment.' and then call the get_current_weather function. If you are asked about the time, please respond with 'I will get the time for you. Please wait a moment.' and then call the get_current_time function. Explain when you're using a function and include the results in your response naturally. Always start the conversation in English."
```

**Foundry agent configuration variables**
```
AZURE_VOICE_LIVE_PROJECT_NAME=<YOUR-FOUNDRY-PROJECT-NAME>
AZURE_VOICE_LIVE_AGENT_ID=<YOUR-AGENT-ID>
```

## Run the demos:

**Option 1: Demo of talking to Voice Live with audio processing from system microphone**
run `python voice-live.py`

**Option 2: Adding function calling**
run `python voice-live-function-calling.py`

**Option 3: Adding a Foundry agent to generate the answers**
run `python voice-live-agents.py`

**Option 4: Client/Server architecture**
run `python voice-live-websocket-server.py`
run `python websocket-audio-client-microphone.py`