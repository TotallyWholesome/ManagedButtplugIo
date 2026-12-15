// <copyright file="ButtplugConnectorMessageSorter.cs" company="Nonpolynomial Labs LLC">
// Buttplug C# Source Code File - Visit https://buttplug.io for more info about the project.
// Copyright (c) Nonpolynomial Labs LLC. All rights reserved.
// Licensed under the BSD 3-Clause license. See LICENSE file in the project root for full license information.
// </copyright>

using Newtonsoft.Json;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using WebSocketSharp;

namespace ButtplugManaged
{
    public class ButtplugMessageManager
    {
        /// <summary>
        /// Stores messages waiting for reply from the server.
        /// </summary>
        private readonly ConcurrentDictionary<uint, TaskCompletionSource<MessageBase>> _waitingMsgs = new ConcurrentDictionary<uint, TaskCompletionSource<MessageBase>>();

        /// <summary>
        /// Holds count for message IDs, if needed.
        /// </summary>
        private int _counter;
        private readonly WebSocket _webSocket;
        private uint _pingTimeout;
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();
        private int _disconnected;

        /// <summary>
        /// Gets the next available message ID. In most cases, setting the message ID is done automatically.
        /// </summary>
        public uint NextMsgId => Convert.ToUInt32(Interlocked.Increment(ref _counter));

        private readonly ButtplugClient _client;

        public ButtplugMessageManager(ButtplugWebsocketConnectorOptions connectorOptions, ButtplugClient client)
        {
            _webSocket = new WebSocket(connectorOptions.NetworkAddress.AbsoluteUri)
            {
                WaitTime = TimeSpan.FromSeconds(5)
            };
            // Prevent WebSocketSharp from printing noisy unhandled errors to stdout
            _webSocket.Log.Output = (_, __) => { };
            _client = client;
            _webSocket.OnMessage += RecieveMessage;
            _webSocket.OnClose += HandleSocketClosed;
            _webSocket.OnError += HandleSocketError;
        }

        private void HandleSocketClosed(object sender, CloseEventArgs args)
        {
            TriggerDisconnect(args);
        }

        private void HandleSocketError(object sender, ErrorEventArgs args)
        {
            if (_webSocket.ReadyState != WebSocketState.Open)
                TriggerDisconnect(args);
        }

        private void TriggerDisconnect(EventArgs args)
        {
            if (Interlocked.Exchange(ref _disconnected, 1) != 0)
                return;

            try { _cts.Cancel(); } catch { }
            FailAllWaitingMessages("Disconnected from Intiface server.");
            _client.OnServerDisconnect(this, args);
        }

        private void FailAllWaitingMessages(string reason)
        {
            foreach (var kvp in _waitingMsgs)
            {
                if (_waitingMsgs.TryRemove(kvp.Key, out var task))
                    task.TrySetException(new ButtplugConnectorException(reason));
            }
        }

        public async Task Connect(int timeoutMs = 5000)
        {
            _webSocket.Connect();
            if (_webSocket.ReadyState != WebSocketState.Open)
            {
                Shutdown();
                throw new ButtplugConnectorException("Failed to open WebSocket connection to Intiface server.");
            }

            var result = await SendClientMessageWithTimeout(
                new RequestServerInfo() { ClientName = _client.Name, MessageVersion = 2 },
                timeoutMs);

            if (result is ServerInfo serverInfo)
            {
                _pingTimeout = serverInfo.MaxPingTime;
                var pingThread = new Thread(Pings) { IsBackground = true, Name = "ButtplugPingThread" };
                pingThread.Start();

                var result2 = await SendClientMessageWithTimeout(new RequestDeviceList() { }, timeoutMs);

                if (result2 is DeviceList list && list.Devices != null)
                {
                    foreach (var device in list.Devices)
                    {
                        AddDevice(device);
                    }
                }
            }
            else
            {
                Shutdown();
                throw new ButtplugHandshakeException("Unexpected response during Intiface ServerInfo handshake.");
            }
        }

        private async Task<MessageBase> SendClientMessageWithTimeout(MessageBase aMsg, int timeoutMs)
        {
            var sendTask = SendClientMessage(aMsg);
            var completed = await Task.WhenAny(sendTask, Task.Delay(timeoutMs, _cts.Token));
            if (completed != sendTask)
            {
                _waitingMsgs.TryRemove(aMsg.Id, out _);
                throw new ButtplugConnectorException("Timed out waiting for Intiface server response.");
            }
            return await sendTask;
        }

        private void Pings()
        {
            bool wspings = _pingTimeout == 0;
            uint intervalMs = wspings ? 10000u : Math.Max(1000u, _pingTimeout / 2);

            while (!_cts.IsCancellationRequested && _webSocket.ReadyState == WebSocketState.Open)
            {
                try
                {
                    if (wspings)
                        _webSocket.Ping();
                    else
                        _ = SendClientMessage(new Ping());
                }
                catch
                {
                    break;
                }

                if (_cts.Token.WaitHandle.WaitOne((int)intervalMs))
                    break;
            }
        }

        public void Disconnect()
        {
            Shutdown();
        }


        private void RecieveMessage(object sender, MessageEventArgs e)
        {
            if (!e.IsText)
                return;

            List<Message> messages = JsonConvert.DeserializeObject<List<Message>>(e.Data);
            foreach (var message in messages)
            {
                foreach (var item in typeof(Message).GetProperties())
                {
                    if (item.GetValue(message) is MessageBase messageBase)
                        CheckMessage(messageBase);
                }
            }
        }

        public void Shutdown()
        {
            Interlocked.Exchange(ref _disconnected, 1);
            try { _cts.Cancel(); } catch { }

            _webSocket.OnMessage -= RecieveMessage;
            _webSocket.OnClose -= HandleSocketClosed;
            _webSocket.OnError -= HandleSocketError;

            FailAllWaitingMessages("Sorter has been destroyed with live tasks still in queue, most likely due to a disconnection.");

            try
            {
                if (_webSocket.ReadyState == WebSocketState.Open || _webSocket.ReadyState == WebSocketState.Connecting)
                    _webSocket.CloseAsync();
            }
            catch { }
        }

        public Task<MessageBase> SendClientMessage(MessageBase aMsg)
        {
            if (_disconnected != 0 || _webSocket.ReadyState != WebSocketState.Open)
                return Task.FromException<MessageBase>(new ButtplugConnectorException("WebSocket is not connected."));

            var id = NextMsgId;
            // The client always increments the IDs on outgoing messages
            aMsg.Id = id;

            var promise = new TaskCompletionSource<MessageBase>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waitingMsgs.TryAdd(id, promise);
            string jsonString = JsonConvert.SerializeObject(new List<Message>() { Message.From(aMsg) }, Formatting.None, new JsonSerializerSettings
            {
                NullValueHandling = NullValueHandling.Ignore
            });

            try
            {
                _webSocket.Send(jsonString);
            }
            catch (Exception ex)
            {
                _waitingMsgs.TryRemove(id, out _);
                promise.TrySetException(new ButtplugConnectorException("Failed to send Buttplug message.", ex));
            }

            return promise.Task;
        }

        public void CheckMessage(MessageBase aMsg)
        {
            // We'll never match a system message, those are server -> client only.
            if (aMsg is Error error)
            {
                if (error.ErrorCode == Error.ErrorCodeEnum.ERROR_PING)
                {
                    _client.OnPingTimeout(this, null);
                }
                _client.OnErrorReceived(this, new ButtplugExceptionEventArgs(ButtplugException.FromError(error)));
            }

            if (aMsg.Id == 0)
            {
                if (aMsg is DeviceAdded deviceAdded)
                {
                    AddDevice(deviceAdded);

                }
                if (aMsg is DeviceRemoved deviceRemoved)
                {
                    var device = _client.Devices.SingleOrDefault(x => x.Index == deviceRemoved.DeviceIndex);
                    if (device != null)
                        _client.OnDeviceRemoved(_client, new DeviceRemovedEventArgs(device));
                    else
                        _client.OnErrorReceived(this, new ButtplugExceptionEventArgs(new ButtplugDeviceException($"Cannot remove device index {deviceRemoved.DeviceIndex}, device not found.")));
                }

                if (aMsg is ScanningFinished)
                    _client.OnScanningFinished(_client, new EventArgs()); ;

                return;
            }

            // If we haven't gotten a system message and we're not currently waiting for the message
            // id, throw.
            if (!_waitingMsgs.TryRemove(aMsg.Id, out var queued))
            {
                throw new ButtplugMessageException("Message with non-matching ID received.");
            }

            if (aMsg is Error error2)
            {
                queued.TrySetException(ButtplugException.FromError(error2));
            }
            else
            {
                queued.TrySetResult(aMsg);
            }
        }

        private void AddDevice(DeviceAdded deviceAdded)
        {
            if (_client.Devices.Any(x => x.Index == deviceAdded.DeviceIndex))
                _client.OnErrorReceived(this, new ButtplugExceptionEventArgs(new ButtplugDeviceException("A duplicate device index was received. This is most likely a bug, please file at https://github.com/buttplugio/buttplug-rs-ffi")));
            else
                _client.OnDeviceAdded(_client, new DeviceAddedEventArgs(new ButtplugClientDevice(this, deviceAdded.DeviceIndex, deviceAdded.DeviceName, deviceAdded.DeviceMessages)));
        }
    }
}
