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

public class ShortArrayBlockEncoding
        implements BlockEncoding
{
    public static final String NAME = "SHORT_ARRAY";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return ShortArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        ShortArrayBlock shortArrayBlock = (ShortArrayBlock) block;
        int positionCount = shortArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);

        int rawOffset = shortArrayBlock.getRawValuesOffset();
        @Nullable
        long[] valueIsValid = shortArrayBlock.getRawValueIsValid();
        short[] rawValues = shortArrayBlock.getRawValues();

        encodeValidityAsLongs(sliceOutput, valueIsValid, rawOffset, positionCount);

        if (valueIsValid == null) {
            sliceOutput.writeShorts(rawValues, rawOffset, positionCount);
        }
        else {
            compactShortsWithNulls(sliceOutput, rawValues, valueIsValid, rawOffset, positionCount);
        }
    }

    @Override
    public ShortArrayBlock readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        int positionCount = sliceInput.readInt();

        long[] valueIsValid = decodeValidityAsLongs(sliceInput, positionCount);
        if (valueIsValid == null) {
            short[] values = new short[positionCount];
            sliceInput.readShorts(values);
            return new ShortArrayBlock(0, positionCount, null, values);
        }

        return expandShortsWithNulls(sliceInput, positionCount, valueIsValid);
    }

    static void compactShortsWithNulls(SliceOutput sliceOutput, short[] values, long[] valueIsValid, int offset, int length)
    {
        checkFromIndexSize(offset, length, values.length);
        short[] compacted = new short[length];
        int compactedIndex = 0;
        for (int position = 0; position < length; position++) {
            if (isSet(valueIsValid, offset, position)) {
                compacted[compactedIndex++] = values[position + offset];
            }
        }
        sliceOutput.writeInt(compactedIndex);
        sliceOutput.writeShorts(compacted, 0, compactedIndex);
    }

    static ShortArrayBlock expandShortsWithNulls(SliceInput sliceInput, int positionCount, long[] valueIsValid)
    {
        short[] values = new short[positionCount];
        int nonNullPositionCount = sliceInput.readInt();
        short[] compacted = new short[nonNullPositionCount];
        sliceInput.readShorts(compacted);

        int compactedIndex = 0;
        for (int position = 0; position < positionCount; position++) {
            if (isSet(valueIsValid, 0, position)) {
                values[position] = compacted[compactedIndex++];
            }
        }
        return new ShortArrayBlock(0, positionCount, valueIsValid, values);
    }
}
