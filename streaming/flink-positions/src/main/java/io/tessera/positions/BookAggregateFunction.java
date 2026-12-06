package io.tessera.positions;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Book totals (long/short MV, gross, net, day and unrealised P&L in USD), keyed by book_id. */
public class BookAggregateFunction extends KeyedProcessFunction<String, MtmRow, Mtm.BookTotals> {
    private transient MapState<String, MtmRow> rows;

    @Override
    public void open(OpenContext context) {
        rows = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("rows", Types.STRING, TypeInformation.of(MtmRow.class)));
    }

    @Override
    public void processElement(MtmRow row, Context ctx, Collector<Mtm.BookTotals> out) throws Exception {
        rows.put(row.securityId(), row);
        List<MtmRow> all = new ArrayList<>();
        rows.values().forEach(all::add);
        out.collect(Mtm.totals(row.bookId(), all));
    }
}
