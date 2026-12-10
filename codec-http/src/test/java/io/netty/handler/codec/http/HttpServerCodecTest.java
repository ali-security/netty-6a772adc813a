/*
 * Copyright 2012 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.CharsetUtil;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;

import static org.hamcrest.CoreMatchers.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HttpServerCodecTest {

    /**
     * Testcase for https://github.com/netty/netty/issues/433
     */
    @Test
    public void testUnfinishedChunkedHttpRequestIsLastFlag() throws Exception {

        int maxChunkSize = 2000;
        HttpServerCodec httpServerCodec = new HttpServerCodec(1000, 1000, maxChunkSize);
        EmbeddedChannel decoderEmbedder = new EmbeddedChannel(httpServerCodec);

        int totalContentLength = maxChunkSize * 5;
        decoderEmbedder.writeInbound(Unpooled.copiedBuffer(
                "PUT /test HTTP/1.1\r\n" +
                "Content-Length: " + totalContentLength + "\r\n" +
                "\r\n", CharsetUtil.UTF_8));

        int offeredContentLength = (int) (maxChunkSize * 2.5);
        decoderEmbedder.writeInbound(prepareDataChunk(offeredContentLength));
        decoderEmbedder.finish();

        HttpMessage httpMessage = decoderEmbedder.readInbound();
        assertNotNull(httpMessage);

        boolean empty = true;
        int totalBytesPolled = 0;
        for (;;) {
            HttpContent httpChunk = decoderEmbedder.readInbound();
            if (httpChunk == null) {
                break;
            }
            empty = false;
            totalBytesPolled += httpChunk.content().readableBytes();
            assertFalse(httpChunk instanceof LastHttpContent);
            httpChunk.release();
        }
        assertFalse(empty);
        assertEquals(offeredContentLength, totalBytesPolled);
    }

    @Test
    public void test100Continue() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec(), new HttpObjectAggregator(1024));

        // Send the request headers.
        ch.writeInbound(Unpooled.copiedBuffer(
                "PUT /upload-large HTTP/1.1\r\n" +
                "Expect: 100-continue\r\n" +
                "Content-Length: 1\r\n\r\n", CharsetUtil.UTF_8));

        // Ensure the aggregator generates nothing.
        assertThat(ch.readInbound(), is(nullValue()));

        // Ensure the aggregator writes a 100 Continue response.
        ByteBuf continueResponse = ch.readOutbound();
        assertThat(continueResponse.toString(CharsetUtil.UTF_8), is("HTTP/1.1 100 Continue\r\n\r\n"));
        continueResponse.release();

        // But nothing more.
        assertThat(ch.readOutbound(), is(nullValue()));

        // Send the content of the request.
        ch.writeInbound(Unpooled.wrappedBuffer(new byte[] { 42 }));

        // Ensure the aggregator generates a full request.
        FullHttpRequest req = ch.readInbound();
        assertThat(req.headers().get(HttpHeaderNames.CONTENT_LENGTH), is("1"));
        assertThat(req.content().readableBytes(), is(1));
        assertThat(req.content().readByte(), is((byte) 42));
        req.release();

        // But nothing more.
        assertThat(ch.readInbound(), is(nullValue()));

        // Send the actual response.
        FullHttpResponse res = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.CREATED);
        res.content().writeBytes("OK".getBytes(CharsetUtil.UTF_8));
        res.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 2);
        ch.writeOutbound(res);

        // Ensure the encoder handles the response after handling 100 Continue.
        ByteBuf encodedRes = ch.readOutbound();
        assertThat(encodedRes.toString(CharsetUtil.UTF_8),
                   is("HTTP/1.1 201 Created\r\n" + HttpHeaderNames.CONTENT_LENGTH + ": 2\r\n\r\nOK"));
        encodedRes.release();

        ch.finish();
    }

    @Test
    public void testChunkedHeadResponse() {
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        // Send the request headers.
        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(
                "HEAD / HTTP/1.1\r\n\r\n", CharsetUtil.UTF_8)));

        HttpRequest request = ch.readInbound();
        assertEquals(HttpMethod.HEAD, request.method());
        LastHttpContent content = ch.readInbound();
        assertFalse(content.content().isReadable());
        content.release();

        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        HttpUtil.setTransferEncodingChunked(response, true);
        assertTrue(ch.writeOutbound(response));
        assertTrue(ch.writeOutbound(LastHttpContent.EMPTY_LAST_CONTENT));
        assertTrue(ch.finish());

        ByteBuf buf = ch.readOutbound();
        assertEquals("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", buf.toString(CharsetUtil.US_ASCII));
        buf.release();

        buf = ch.readOutbound();
        assertFalse(buf.isReadable());
        buf.release();

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testChunkedHeadFullHttpResponse() {
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        // Send the request headers.
        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(
                "HEAD / HTTP/1.1\r\n\r\n", CharsetUtil.UTF_8)));

        HttpRequest request = ch.readInbound();
        assertEquals(HttpMethod.HEAD, request.method());
        LastHttpContent content = ch.readInbound();
        assertFalse(content.content().isReadable());
        content.release();

        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        HttpUtil.setTransferEncodingChunked(response, true);
        assertTrue(ch.writeOutbound(response));
        assertTrue(ch.finish());

        ByteBuf buf = ch.readOutbound();
        assertEquals("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", buf.toString(CharsetUtil.US_ASCII));
        buf.release();

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testConnectionClosedAfterResponseWhenBothTransferEncodingAndContentLengthRfc9112() {
        // We reject these requests by default.
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        String requestStr = "POST / HTTP/1.1\r\n" +
                "Host: example.com\r\n" +
                "Content-Length: 5\r\n" +
                "Transfer-Encoding: chunked\r\n\r\n" +
                "0\r\n\r\n";

        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(requestStr, CharsetUtil.US_ASCII)));

        HttpRequest request = ch.readInbound();
        assertTrue(request.decoderResult().isFailure());
        assertThat(request.decoderResult().cause(), instanceOf(ContentLengthNotAllowedException.class));
        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testConnectionClosedAfterResponseWhenBothTransferEncodingAndContentLengthRfc7230() throws Exception {
        // Leniency, or "RFC 7230" mode, can be configured but the connection is then closed after.
        HttpServerCodec codec = new HttpServerCodec();
        HttpObjectDecoderTestUtils.setUseRfc9112TransferEncoding(codec, false);
        EmbeddedChannel ch = new EmbeddedChannel(codec);

        String requestStr = "POST / HTTP/1.1\r\n" +
                "Host: example.com\r\n" +
                "Content-Length: 5\r\n" +
                "Transfer-Encoding: chunked\r\n\r\n" +
                "0\r\n\r\n";

        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(requestStr, CharsetUtil.US_ASCII)));

        HttpRequest request = ch.readInbound();
        assertFalse(request.decoderResult().isFailure());
        assertFalse(HttpUtil.isKeepAlive(request));
        LastHttpContent content = ch.readInbound();
        ReferenceCountUtil.release(content);

        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        HttpUtil.setContentLength(response, 0);

        assertTrue(ch.writeOutbound(response));
        // Channel should be closed after the response is written
        assertFalse(ch.isOpen());

        ReferenceCountUtil.release(ch.readOutbound());
        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testHeadResponseHasNoContentAfterInterimResponse() {
        // A 1xx interim response must not consume an entry of the method queue, as it is not the
        // final response for the queued request.
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        // Send a single HEAD request. Method queue = [HEAD].
        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(
                "HEAD /a HTTP/1.1\r\nHost: a\r\n\r\n", CharsetUtil.UTF_8)));
        HttpRequest request = ch.readInbound();
        assertEquals(HttpMethod.HEAD, request.method());
        LastHttpContent requestContent = ch.readInbound();
        assertFalse(requestContent.content().isReadable());
        requestContent.release();

        // Write a 103 Early Hints interim response. The HEAD entry must stay in the queue.
        FullHttpResponse earlyHints = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                new HttpResponseStatus(103, "Early Hints"));
        assertTrue(ch.writeOutbound(earlyHints));
        ByteBuf earlyHintsBuf = ch.readOutbound();
        assertEquals("HTTP/1.1 103 Early Hints\r\n\r\n", earlyHintsBuf.toString(CharsetUtil.US_ASCII));
        earlyHintsBuf.release();

        // Now write the final response for the HEAD request, with content attached.
        FullHttpResponse finalResponse = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                Unpooled.copiedBuffer("body", CharsetUtil.UTF_8));
        finalResponse.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 4);
        assertTrue(ch.writeOutbound(finalResponse));

        // A HEAD response must never carry a body per RFC 9110 section 9.3.2, regardless of
        // any interim responses sent before it.
        ByteBuf buf = ch.readOutbound();
        assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n", buf.toString(CharsetUtil.US_ASCII));
        buf.release();

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testPipelinedResponseContentPreservedAfterInterimResponse() {
        // A 1xx interim response for one pipelined request must not consume a method queue entry,
        // so the queue order is preserved for the remaining pipelined requests.
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        // Pipeline two requests: GET /a then HEAD /b. Method queue = [GET, HEAD].
        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(
                "GET /a HTTP/1.1\r\nHost: a\r\n\r\n" +
                "HEAD /b HTTP/1.1\r\nHost: a\r\n\r\n", CharsetUtil.UTF_8)));

        HttpRequest requestA = ch.readInbound();
        assertEquals(HttpMethod.GET, requestA.method());
        LastHttpContent requestAContent = ch.readInbound();
        assertFalse(requestAContent.content().isReadable());
        requestAContent.release();

        HttpRequest requestB = ch.readInbound();
        assertEquals(HttpMethod.HEAD, requestB.method());
        LastHttpContent requestBContent = ch.readInbound();
        assertFalse(requestBContent.content().isReadable());
        requestBContent.release();

        // Send a 1xx interim response for /a. The queue must stay at [GET, HEAD].
        FullHttpResponse earlyHints = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                new HttpResponseStatus(103, "Early Hints"));
        assertTrue(ch.writeOutbound(earlyHints));
        ByteBuf earlyHintsBuf = ch.readOutbound();
        assertEquals("HTTP/1.1 103 Early Hints\r\n\r\n", earlyHintsBuf.toString(CharsetUtil.US_ASCII));
        earlyHintsBuf.release();

        // Now send the final response to /a, with content attached.
        FullHttpResponse finalResponseA = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                Unpooled.copiedBuffer("body-a", CharsetUtil.UTF_8));
        finalResponseA.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 6);
        assertTrue(ch.writeOutbound(finalResponseA));

        // The GET /a response body must be preserved.
        ByteBuf buf = ch.readOutbound();
        assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 6\r\n\r\nbody-a", buf.toString(CharsetUtil.US_ASCII));
        buf.release();

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testSwitchingProtocolsResponseHasNoContent() {
        // A 101 Switching Protocols response must never carry a body.
        EmbeddedChannel ch = new EmbeddedChannel(new HttpServerCodec());

        // Send a HEAD request that asks to switch protocols. Method queue = [HEAD].
        assertTrue(ch.writeInbound(Unpooled.copiedBuffer(
                "HEAD / HTTP/1.1\r\n" +
                "Host: a\r\n" +
                "Connection: upgrade\r\n" +
                "Upgrade: websocket\r\n\r\n", CharsetUtil.UTF_8)));
        HttpRequest request = ch.readInbound();
        assertEquals(HttpMethod.HEAD, request.method());
        LastHttpContent requestContent = ch.readInbound();
        assertFalse(requestContent.content().isReadable());
        requestContent.release();

        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.SWITCHING_PROTOCOLS);
        response.headers().set(HttpHeaderNames.CONNECTION, "upgrade");
        response.headers().set(HttpHeaderNames.UPGRADE, "websocket");
        assertTrue(ch.writeOutbound(response));
        assertTrue(ch.writeOutbound(LastHttpContent.EMPTY_LAST_CONTENT));

        ByteBuf buf = ch.readOutbound();
        assertEquals("HTTP/1.1 101 Switching Protocols\r\n" +
                "connection: upgrade\r\n" +
                "upgrade: websocket\r\n\r\n", buf.toString(CharsetUtil.US_ASCII));
        buf.release();

        buf = ch.readOutbound();
        assertFalse(buf.isReadable());
        buf.release();

        assertFalse(ch.finishAndReleaseAll());
    }

    private static ByteBuf prepareDataChunk(int size) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < size; ++i) {
            sb.append('a');
        }
        return Unpooled.copiedBuffer(sb.toString(), CharsetUtil.UTF_8);
    }
}
