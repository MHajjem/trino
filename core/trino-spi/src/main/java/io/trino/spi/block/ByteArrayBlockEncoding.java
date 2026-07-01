/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.spi.block;

import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.EncoderUtil.decodeValidityAsLongs;
import static io.trino.spi.block.EncoderUtil.encodeValidityAsLongs;
import static java.util.Objects.checkFromIndexSize;

public class ByteArrayBlockEncoding
        implements BlockEncoding
{
    public static final String NAME = "BYTE_ARRAY";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return ByteArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        ByteArrayBlock byteArrayBlock = (ByteArrayBlock) block;
        int positionCount = byteArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);

        int rawOffset = byteArrayBlock.getRawValuesOffset();
        @Nullable
        long[] valueIsValid = byteArrayBlock.getRawValueIsValid();
        byte[] rawValues = byteArrayBlock.getRawValues();

        encodeValidityAsLongs(sliceOutput, valueIsValid, rawOffset, positionCount);

        if (valueIsValid == null) {
            sliceOutput.writeBytes(rawValues, rawOffset, positionCount);
        }
        else {
            compactBytesWithNulls(sliceOutput, rawValues, valueIsValid, rawOffset, positionCount);
        }
    }

    @Override
    public ByteArrayBlock readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        int positionCount = sliceInput.readInt();

        long[] valueIsValid = decodeValidityAsLongs(sliceInput, positionCount);
        if (valueIsValid == null) {
            byte[] values = new byte[positionCount];
            sliceInput.readBytes(values, 0, values.length);
            return new ByteArrayBlock(0, positionCount, null, values);
        }

        return expandBytesWithNulls(sliceInput, positionCount, valueIsValid);
    }

    static void compactBytesWithNulls(SliceOutput sliceOutput, byte[] values, long[] valueIsValid, int offset, int length)
    {
        checkFromIndexSize(offset, length, values.length);
        byte[] compacted = new byte[length];
        int compactedIndex = 0;
        for (int position = 0; position < length; position++) {
            if (isSet(valueIsValid, offset, position)) {
                compacted[compactedIndex++] = values[position + offset];
            }
        }
        sliceOutput.writeInt(compactedIndex);
        sliceOutput.writeBytes(compacted, 0, compactedIndex);
    }

    static ByteArrayBlock expandBytesWithNulls(SliceInput sliceInput, int positionCount, long[] valueIsValid)
    {
        byte[] values = new byte[positionCount];
        int nonNullPositionCount = sliceInput.readInt();
        byte[] compacted = new byte[nonNullPositionCount];
        sliceInput.readBytes(compacted, 0, compacted.length);

        int compactedIndex = 0;
        for (int position = 0; position < positionCount; position++) {
            if (isSet(valueIsValid, 0, position)) {
                values[position] = compacted[compactedIndex++];
            }
        }
        return new ByteArrayBlock(0, positionCount, valueIsValid, values);
    }
}
