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

public class IntArrayBlockEncoding
        implements BlockEncoding
{
    public static final String NAME = "INT_ARRAY";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return IntArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        IntArrayBlock intArrayBlock = (IntArrayBlock) block;
        int positionCount = intArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);

        int rawOffset = intArrayBlock.getRawValuesOffset();
        @Nullable
        long[] valueIsValid = intArrayBlock.getRawValueIsValid();
        int[] rawValues = intArrayBlock.getRawValues();

        encodeValidityAsLongs(sliceOutput, valueIsValid, rawOffset, positionCount);

        if (valueIsValid == null) {
            sliceOutput.writeInts(rawValues, rawOffset, positionCount);
        }
        else {
            compactIntsWithNulls(sliceOutput, rawValues, valueIsValid, rawOffset, positionCount);
        }
    }

    @Override
    public IntArrayBlock readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        int positionCount = sliceInput.readInt();

        long[] valueIsValid = decodeValidityAsLongs(sliceInput, positionCount);
        if (valueIsValid == null) {
            int[] values = new int[positionCount];
            sliceInput.readInts(values);
            return new IntArrayBlock(0, positionCount, null, values);
        }

        return expandIntsWithNulls(sliceInput, positionCount, valueIsValid);
    }

    static void compactIntsWithNulls(SliceOutput sliceOutput, int[] values, long[] valueIsValid, int offset, int length)
    {
        checkFromIndexSize(offset, length, values.length);
        int[] compacted = new int[length];
        int compactedIndex = 0;
        for (int position = 0; position < length; position++) {
            if (isSet(valueIsValid, offset, position)) {
                compacted[compactedIndex++] = values[position + offset];
            }
        }
        sliceOutput.writeInt(compactedIndex);
        sliceOutput.writeInts(compacted, 0, compactedIndex);
    }

    static IntArrayBlock expandIntsWithNulls(SliceInput sliceInput, int positionCount, long[] valueIsValid)
    {
        int[] values = new int[positionCount];
        int nonNullPositionCount = sliceInput.readInt();
        int[] compacted = new int[nonNullPositionCount];
        sliceInput.readInts(compacted);

        int compactedIndex = 0;
        for (int position = 0; position < positionCount; position++) {
            if (isSet(valueIsValid, 0, position)) {
                values[position] = compacted[compactedIndex++];
            }
        }
        return new IntArrayBlock(0, positionCount, valueIsValid, values);
    }
}
