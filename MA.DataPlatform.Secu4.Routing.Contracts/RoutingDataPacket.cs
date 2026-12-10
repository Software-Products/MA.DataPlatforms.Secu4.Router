// <copyright file="RoutingDataPacket.cs" company="Motion Applied Ltd.">
//
// Copyright 2025 Motion Applied Ltd
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// </copyright>

using MA.DataPlatforms.Secu4.Routing.Contracts.Abstractions;

namespace MA.DataPlatforms.Secu4.Routing.Contracts;

public class RoutingDataPacket
{
    public readonly byte[] Message;
    public readonly string? Key;
    public readonly string Route;
    public readonly DateTime SubmitTime;
    public readonly IMessageMetadata? MessageMetadata;

    public RoutingDataPacket(byte[] message, string route, DateTime submitTime)
        : this(message, route, submitTime, null, null)
    {
    }

    public RoutingDataPacket(byte[] message, string route, DateTime submitTime, string? key)
        : this(message, route, submitTime, key, null)
    {
    }

    public RoutingDataPacket(byte[] message, string route, DateTime submitTime, string? key, IMessageMetadata? messageMetadata)
    {
        this.Route = route;
        this.SubmitTime = submitTime;
        this.Message = message;
        this.Key = key;
        this.MessageMetadata = messageMetadata;
    }
}
