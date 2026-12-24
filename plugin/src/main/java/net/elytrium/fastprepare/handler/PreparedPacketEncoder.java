/*
 * Copyright (C) 2021 - 2023 Elytrium
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package net.elytrium.fastprepare.handler;

import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import java.util.function.Function;
import net.elytrium.fastprepare.PreparedPacket;
import net.elytrium.fastprepare.PreparedPacketFactory;
import net.elytrium.fastprepare.dummy.DummyPacket;

public class PreparedPacketEncoder extends ChannelOutboundHandlerAdapter {

  private final ProtocolVersion protocolVersion;
  private final boolean shouldCopy;
  private final Function<ByteBuf, ByteBuf> duplicateFunction;
  private PreparedPacketFactory factory;
  private boolean shouldSendUncompressed = true;

  public PreparedPacketEncoder(PreparedPacketFactory factory, ProtocolVersion protocolVersion, boolean shouldCopy) {
    this.factory = factory;
    this.protocolVersion = protocolVersion;
    this.shouldCopy = shouldCopy;
    this.duplicateFunction = null;
  }

  public PreparedPacketEncoder(PreparedPacketFactory factory, ProtocolVersion protocolVersion, Function<ByteBuf, ByteBuf> duplicateFunction) {
    this.factory = factory;
    this.protocolVersion = protocolVersion;
    this.shouldCopy = false;
    this.duplicateFunction = duplicateFunction;
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    if (msg instanceof DummyPacket) {
      return;
    }

    if (msg instanceof PreparedPacket preparedPacket) {
      if (this.factory.isCompatibilityMode()) {
        ByteBuf uncompressedPacket = preparedPacket.getUncompressedPackets(this.protocolVersion);
        if (uncompressedPacket == null) {
          throw new IllegalStateException("Failed to find compatible uncompressed packet for " + this.protocolVersion);
        }

        ByteBuf uncompressed = uncompressedPacket.retainedSlice();
        try {
          while (uncompressed.isReadable()) {
            int length = ProtocolUtils.readVarInt(uncompressed);
            ctx.write(PreparedPacketEncoder.copy(ctx, uncompressed, uncompressed.readerIndex(), length), promise);
            uncompressed.skipBytes(length);
            if (!promise.isVoid()) {
              promise = ctx.newPromise();
            }
          }
        } finally {
          uncompressed.release();
        }
        return;
      }

      ByteBuf cachedPacket = this.isSendUncompressed()
          ? preparedPacket.getUncompressedPackets(this.protocolVersion) : preparedPacket.getPackets(this.protocolVersion);

      if (cachedPacket == null) {
        throw new IllegalStateException("Current PreparedPacket is not prepared for " + this.protocolVersion);
      }

      ctx.write(this.duplicate(ctx, cachedPacket), promise);
    } else if (msg instanceof MinecraftPacket && !this.factory.isCompatibilityMode()) {
      if (this.isSendUncompressed()) {
        ctx.write(this.factory.encodeSingle((MinecraftPacket) msg, this.protocolVersion, false, ctx), promise);
      } else {
        ctx.write(this.factory.encodeSingle((MinecraftPacket) msg, this.protocolVersion, this.factory.isCompressionEnabled(), ctx), promise);
      }
    } else {
      ctx.write(msg, promise);
    }
  }

  private ByteBuf duplicate(ChannelHandlerContext ctx, ByteBuf cachedPacket) {
    if (this.duplicateFunction != null) {
      return this.duplicateFunction.apply(cachedPacket);
    }

    if (this.shouldCopy) {
      ByteBuf source = cachedPacket.retainedDuplicate();
      try {
        return PreparedPacketEncoder.copy(ctx, source, source.readerIndex(), source.readableBytes());
      } finally {
        source.release();
      }
    }

    return cachedPacket.retainedDuplicate();
  }

  private static ByteBuf copy(ChannelHandlerContext ctx, ByteBuf source, int index, int length) {
    ByteBuf copy = ctx.alloc().buffer(length);
    try {
      return copy.writeBytes(source, index, length);
    } catch (RuntimeException e) {
      copy.release();
      throw e;
    }
  }

  public boolean isSendUncompressed() {
    return this.factory.shouldSaveUncompressed() && this.shouldSendUncompressed;
  }

  public PreparedPacketFactory getFactory() {
    return this.factory;
  }

  public void setFactory(PreparedPacketFactory factory) {
    this.factory = factory;
  }

  public void setShouldSendUncompressed(boolean shouldSendUncompressed) {
    this.shouldSendUncompressed = shouldSendUncompressed;
  }
}
