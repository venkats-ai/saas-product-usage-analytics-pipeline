# SaaS Product Usage Analytics Pipeline
An end-to-end batch analytics pipeline for SaaS product-usage events. The project uses Python to ingest data, Amazon S3 as the landing area, Apache Airflow for orchestration, Snowflake for data storage and processing, and dbt for analytical transformations and tests.

---
## What the pipeline does
1. Produces SaaS usage events as newline-delimited JSON (NDJSON).
2. Publishes immutable event files to an S3 landing location and writes a manifest for each batch.
3. Uses an Airflow DAG to coordinate ingestion, transformation, reconciliation, and run status.
4. Loads manifest-listed files into Snowflake's Bronze layer.
5. Validates events and classifies them as valid unique events, duplicates, or invalid/conflicting records.
6. Builds Silver and Gold analytical models, including user history using Slowly Changing Dimension Type 2 (SCD2).
7. Reconciles batch-level counts and records the final run status.
---

## Pipeline Skeleton


```drawio
<mxfile>
  <diagram id="EsSdsKS_8o7r5uagiUUM" name="Page-1">
    <mxGraphModel dx="2" dy="1" grid="0" gridSize="10" guides="1" tooltips="0" connect="0" arrows="0" fold="0" page="0" pageScale="1" pageWidth="850" pageHeight="1100" math="0" shadow="0">
      <root>
        <mxCell id="jp92ROYD0dAUnnjtoZbk-0" />
        <mxCell id="jp92ROYD0dAUnnjtoZbk-1" parent="jp92ROYD0dAUnnjtoZbk-0" />
        <UserObject label="" mermaidData="{&#xa;  &quot;data&quot;: &quot;flowchart LR\r\n    APP[\&quot;Producer script&lt;br/&gt;NDJSON events\&quot;]\r\n    S3[(\&quot;S3 landing&lt;br/&gt;Immutable files&lt;br/&gt;Manifest: batch_id, file, record_count\&quot;)]\r\n\r\n    subgraph AF[\&quot;Airflow in Docker — Control Plane\&quot;]\r\n        A0[\&quot;0. Initialize RUN_LOG&lt;br/&gt;STARTED\&quot;]\r\n        A1[\&quot;1. Wait for manifest\&quot;]\r\n        A2[\&quot;2. COPY INTO&lt;br/&gt;Manifest files, no FORCE&lt;br/&gt;ON_ERROR = CONTINUE\&quot;]\r\n        A3[\&quot;3. dbt build&lt;br/&gt;Classification + SCD2 + facts&lt;br/&gt;and tests\&quot;]\r\n        A4[\&quot;4. Reconcile batch counts&lt;br/&gt;Mark SUCCEEDED\&quot;]\r\n        STATE[\&quot;DAG run ends FAILED&lt;br/&gt;After retries exhausted\&quot;]\r\n        FAIL[\&quot;DAG-level on_failure_callback&lt;br/&gt;Mark FAILED\&quot;]\r\n\r\n        A0 --&gt; A1 --&gt; A2 --&gt; A3 --&gt; A4\r\n        STATE --&gt; FAIL\r\n    end\r\n\r\n    subgraph SF[\&quot;Snowflake — Data Plane\&quot;]\r\n        STAGE[\&quot;External stage&lt;br/&gt;Storage integration\&quot;]\r\n\r\n        BRONZE[(\&quot;BRONZE.RAW_EVENTS&lt;br/&gt;VARIANT&lt;br/&gt;filename, row number,&lt;br/&gt;content key, ingested_at,&lt;br/&gt;batch_id\&quot;)]\r\n\r\n        INGEST[(\&quot;OPS.INGEST_AUDIT&lt;br/&gt;batch_id, file, checksum,&lt;br/&gt;expected_rows, parsed_rows,&lt;br/&gt;loaded_rows, query_id, status\&quot;)]\r\n\r\n        CLASSIFY[\&quot;Classify&lt;br/&gt;Validate first, then deduplicate&lt;br/&gt;against existing Silver + current batch\&quot;]\r\n\r\n        SILVER[(\&quot;SILVER.STG_EVENTS&lt;br/&gt;Valid unique events\&quot;)]\r\n\r\n        DUPES[(\&quot;SILVER.DUPLICATE_EVENTS&lt;br/&gt;Exact duplicate records\&quot;)]\r\n\r\n        QUAR[(\&quot;QUARANTINE.ERROR_EVENTS&lt;br/&gt;Business-invalid records&lt;br/&gt;and conflicting event IDs\&quot;)]\r\n\r\n        FACTS[(\&quot;GOLD.FACTS&lt;br/&gt;+ AGGREGATES\&quot;)]\r\n\r\n        CHANGES[\&quot;Extract user state-change events&lt;br/&gt;LAG detects changed attributes\&quot;]\r\n\r\n        SCD[(\&quot;GOLD.DIM_USERS_SCD2&lt;br/&gt;LEAD derives valid_to\&quot;)]\r\n\r\n        LOG[(\&quot;OPS.RUN_LOG&lt;br/&gt;run_id, batch_id, status,&lt;br/&gt;counts, timestamps,&lt;br/&gt;reconciliation result\&quot;)]\r\n\r\n        STAGE --&gt; BRONZE --&gt; CLASSIFY\r\n\r\n        CLASSIFY --&gt;|Valid and unique| SILVER\r\n        CLASSIFY --&gt;|Valid duplicate| DUPES\r\n        CLASSIFY --&gt;|Invalid or conflicting| QUAR\r\n\r\n        SILVER --&gt; FACTS\r\n        SILVER --&gt; CHANGES --&gt; SCD\r\n    end\r\n\r\n    APP --&gt; S3 --&gt; STAGE\r\n\r\n    A0 -. Initialize STARTED .-&gt; LOG\r\n\r\n    A2 -. Persist COPY output&lt;br/&gt;and recover missing audit .-&gt; INGEST\r\n\r\n    A3 -. Execute dbt models .-&gt; CLASSIFY\r\n    A3 -. Build .-&gt; FACTS\r\n    A3 -. Build .-&gt; SCD\r\n\r\n    A4 -. Read manifest .-&gt; S3\r\n    A4 -. Read per-file outcomes .-&gt; INGEST\r\n    A4 -. Reconcile .-&gt; BRONZE\r\n    A4 -. Reconcile .-&gt; SILVER\r\n    A4 -. Reconcile .-&gt; DUPES\r\n    A4 -. Reconcile .-&gt; QUAR\r\n\r\n    A4 --&gt;|Record SUCCEEDED| LOG\r\n    FAIL --&gt;|Record FAILED| LOG&quot;,&#xa;  &quot;config&quot;: null&#xa;}" id="5HyXOkEGfYyjF9L4fgle-0">
          <mxCell connectable="0" parent="jp92ROYD0dAUnnjtoZbk-1" style="group;transparentBounds=1;editIcon=1;lockedGroup=0;groupPadding=10;" vertex="1">
            <mxGeometry as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Airflow in Docker — Control Plane" mermaidId="n:AF" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Airflow in Docker — Control Plane" id="jp92ROYD0dAUnnjtoZbk-2">
          <mxCell parent="5HyXOkEGfYyjF9L4fgle-0" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="566" width="1462" x="10" y="495" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="0. Initialize RUN_LOG&#xa;STARTED" mermaidId="n:A0" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="0. Initialize RUN_LOG&#xa;STARTED" id="jp92ROYD0dAUnnjtoZbk-3">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="215" x="35" y="416" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="1. Wait for manifest" mermaidId="n:A1" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="1. Wait for manifest" id="jp92ROYD0dAUnnjtoZbk-4">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="204" x="300" y="467" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="2. COPY INTO&#xa;Manifest files, no FORCE&#xa;ON_ERROR = CONTINUE" mermaidId="n:A2" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="2. COPY INTO&#xa;Manifest files, no FORCE&#xa;ON_ERROR = CONTINUE" id="jp92ROYD0dAUnnjtoZbk-5">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="235" x="554" y="448" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="3. dbt build&#xa;Classification + SCD2 + facts&#xa;and tests" mermaidId="n:A3" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="3. dbt build&#xa;Classification + SCD2 + facts&#xa;and tests" id="jp92ROYD0dAUnnjtoZbk-6">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="262" x="839" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="4. Reconcile batch counts&#xa;Mark SUCCEEDED" mermaidId="n:A4" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="4. Reconcile batch counts&#xa;Mark SUCCEEDED" id="jp92ROYD0dAUnnjtoZbk-7">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="244" x="1167" y="117" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="DAG run ends FAILED&#xa;After retries exhausted" mermaidId="n:STATE" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="DAG run ends FAILED&#xa;After retries exhausted" id="jp92ROYD0dAUnnjtoZbk-8">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="227" x="857" y="245" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="DAG-level on_failure_callback&#xa;Mark FAILED" mermaidId="n:FAIL" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="DAG-level on_failure_callback&#xa;Mark FAILED" id="jp92ROYD0dAUnnjtoZbk-9">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-2" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="276" x="1151" y="245" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A0-&gt;A1#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.96;entryX=0;entryY=0.5;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-39">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-2" source="jp92ROYD0dAUnnjtoZbk-3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.96;entryX=0;entryY=0.5;" target="jp92ROYD0dAUnnjtoZbk-4">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="275" y="494" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A1-&gt;A2#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.49;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-40">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-2" source="jp92ROYD0dAUnnjtoZbk-4" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.49;" target="jp92ROYD0dAUnnjtoZbk-5">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A2-&gt;A3#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.49;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-41">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-2" source="jp92ROYD0dAUnnjtoZbk-5" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.49;" target="jp92ROYD0dAUnnjtoZbk-6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="814" y="91" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A3-&gt;A4#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.94;exitY=1;entryX=0;entryY=0.51;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-42">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-2" source="jp92ROYD0dAUnnjtoZbk-6" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.94;exitY=1;entryX=0;entryY=0.51;" target="jp92ROYD0dAUnnjtoZbk-7">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1126" y="154" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:STATE-&gt;FAIL#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.51;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-43">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-2" source="jp92ROYD0dAUnnjtoZbk-8" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.51;" target="jp92ROYD0dAUnnjtoZbk-9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Snowflake — Data Plane" mermaidId="n:SF" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Snowflake — Data Plane" id="jp92ROYD0dAUnnjtoZbk-10">
          <mxCell parent="5HyXOkEGfYyjF9L4fgle-0" style="html=1;whiteSpace=wrap;strokeWidth=1;verticalAlign=top;fillColor=light-dark(#ffffde,#1f2020);strokeColor=light-dark(#aaaa33,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="1037" width="1998" x="2085" y="10" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="External stage&#xa;Storage integration" mermaidId="n:STAGE" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="External stage&#xa;Storage integration" id="jp92ROYD0dAUnnjtoZbk-11">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="198" x="52" y="305" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="BRONZE.RAW_EVENTS&#xa;VARIANT&#xa;filename, row number,&#xa;content key, ingested_at,&#xa;batch_id" mermaidId="n:BRONZE" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="BRONZE.RAW_EVENTS&#xa;VARIANT&#xa;filename, row number,&#xa;content key, ingested_at,&#xa;batch_id" id="jp92ROYD0dAUnnjtoZbk-12">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="139" width="198" x="385" y="315" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="OPS.INGEST_AUDIT&#xa;batch_id, file, checksum,&#xa;expected_rows, parsed_rows,&#xa;loaded_rows, query_id, status" mermaidId="n:INGEST" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="OPS.INGEST_AUDIT&#xa;batch_id, file, checksum,&#xa;expected_rows, parsed_rows,&#xa;loaded_rows, query_id, status" id="jp92ROYD0dAUnnjtoZbk-13">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="231" x="35" y="892" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Classify&#xa;Validate first, then deduplicate&#xa;against existing Silver + current batch" mermaidId="n:CLASSIFY" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Classify&#xa;Validate first, then deduplicate&#xa;against existing Silver + current batch" id="jp92ROYD0dAUnnjtoZbk-14">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="93" width="332" x="633" y="390" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="SILVER.STG_EVENTS&#xa;Valid unique events" mermaidId="n:SILVER" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="SILVER.STG_EVENTS&#xa;Valid unique events" id="jp92ROYD0dAUnnjtoZbk-15">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="156" x="1196" y="188" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="SILVER.DUPLICATE_EVENTS&#xa;Exact duplicate records" mermaidId="n:DUPES" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="SILVER.DUPLICATE_EVENTS&#xa;Exact duplicate records" id="jp92ROYD0dAUnnjtoZbk-16">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="205" x="1172" y="624" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="QUARANTINE.ERROR_EVENTS&#xa;Business-invalid records&#xa;and conflicting event IDs" mermaidId="n:QUAR" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="QUARANTINE.ERROR_EVENTS&#xa;Business-invalid records&#xa;and conflicting event IDs" id="jp92ROYD0dAUnnjtoZbk-17">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="222" x="1163" y="392" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="GOLD.FACTS&#xa;+ AGGREGATES" mermaidId="n:FACTS" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="GOLD.FACTS&#xa;+ AGGREGATES" id="jp92ROYD0dAUnnjtoZbk-18">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="121" x="1523" y="625" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Extract user state-change events&#xa;LAG detects changed attributes" mermaidId="n:CHANGES" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Extract user state-change events&#xa;LAG detects changed attributes" id="jp92ROYD0dAUnnjtoZbk-19">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="296" x="1435" y="45" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="GOLD.DIM_USERS_SCD2&#xa;LEAD derives valid_to" mermaidId="n:SCD" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="GOLD.DIM_USERS_SCD2&#xa;LEAD derives valid_to" id="jp92ROYD0dAUnnjtoZbk-20">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="81" width="182" x="1781" y="77" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="OPS.RUN_LOG&#xa;run_id, batch_id, status,&#xa;counts, timestamps,&#xa;reconciliation result" mermaidId="n:LOG" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="OPS.RUN_LOG&#xa;run_id, batch_id, status,&#xa;counts, timestamps,&#xa;reconciliation result" id="jp92ROYD0dAUnnjtoZbk-21">
          <mxCell parent="jp92ROYD0dAUnnjtoZbk-10" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="120" width="193" x="54" y="722" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:STAGE-&gt;BRONZE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.31;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-44">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-11" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.31;" target="jp92ROYD0dAUnnjtoZbk-12">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="326" y="342" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:BRONZE-&gt;CLASSIFY#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.01;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-45">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-12" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.01;" target="jp92ROYD0dAUnnjtoZbk-14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="608" y="385" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Valid and unique" mermaidId="e:CLASSIFY-&gt;SILVER#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.66;exitY=0;entryX=0;entryY=0.4;" mermaidBaseValue="Valid and unique" id="jp92ROYD0dAUnnjtoZbk-46">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.66;exitY=0;entryX=0;entryY=0.4;" target="jp92ROYD0dAUnnjtoZbk-15">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1064" y="206" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Valid duplicate" mermaidId="e:CLASSIFY-&gt;DUPES#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.72;exitY=1;entryX=0;entryY=0.17;" mermaidBaseValue="Valid duplicate" id="jp92ROYD0dAUnnjtoZbk-47">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.72;exitY=1;entryX=0;entryY=0.17;" target="jp92ROYD0dAUnnjtoZbk-16">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1064" y="609" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Invalid or conflicting" mermaidId="e:CLASSIFY-&gt;QUAR#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.47;" mermaidBaseValue="Invalid or conflicting" id="jp92ROYD0dAUnnjtoZbk-48">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-14" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.47;" target="jp92ROYD0dAUnnjtoZbk-17">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1064" y="437" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:SILVER-&gt;FACTS#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0.36;entryY=0;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-49">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-15" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0.36;entryY=0;" target="jp92ROYD0dAUnnjtoZbk-18">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1410" y="229" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:SILVER-&gt;CHANGES#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=0;entryX=0;entryY=0.51;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-50">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-15" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.74;exitY=0;entryX=0;entryY=0.51;" target="jp92ROYD0dAUnnjtoZbk-19">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1410" y="82" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:CHANGES-&gt;SCD#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.15;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-51">
          <mxCell edge="1" parent="jp92ROYD0dAUnnjtoZbk-10" source="jp92ROYD0dAUnnjtoZbk-19" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.51;entryX=0;entryY=0.15;" target="jp92ROYD0dAUnnjtoZbk-20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1756" y="82" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Producer script&#xa;NDJSON events" mermaidId="n:APP" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Producer script&#xa;NDJSON events" id="jp92ROYD0dAUnnjtoZbk-22">
          <mxCell parent="5HyXOkEGfYyjF9L4fgle-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="73" width="169" x="1215" y="43" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="S3 landing&#xa;Immutable files&#xa;Manifest: batch_id, file, record_count" mermaidId="n:S3" mermaidBaseStyle="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="S3 landing&#xa;Immutable files&#xa;Manifest: batch_id, file, record_count" id="jp92ROYD0dAUnnjtoZbk-23">
          <mxCell parent="5HyXOkEGfYyjF9L4fgle-0" style="html=1;shape=cylinder3;boundedLbl=1;backgroundOutline=1;size=10;strokeWidth=1;whiteSpace=wrap;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="101" width="289" x="1614" y="301" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:APP-&gt;S3#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.49;entryX=0;entryY=0.59;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-24">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-22" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.49;entryX=0;entryY=0.59;" target="jp92ROYD0dAUnnjtoZbk-23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="79" />
                <mxPoint x="1538" y="367" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:S3-&gt;STAGE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.51;" mermaidBaseValue="" id="jp92ROYD0dAUnnjtoZbk-25">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-23" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.5;entryX=0;entryY=0.51;" target="jp92ROYD0dAUnnjtoZbk-11">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Initialize STARTED" mermaidId="e:A0-&gt;LOG#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.04;entryX=0.12;entryY=1;" mermaidBaseValue="Initialize STARTED" id="jp92ROYD0dAUnnjtoZbk-26">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-3" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.04;entryX=0.12;entryY=1;" target="jp92ROYD0dAUnnjtoZbk-21">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="285" y="907" />
                <mxPoint x="412" y="907" />
                <mxPoint x="539" y="907" />
                <mxPoint x="682" y="907" />
                <mxPoint x="824" y="907" />
                <mxPoint x="980" y="907" />
                <mxPoint x="1136" y="907" />
                <mxPoint x="1299" y="907" />
                <mxPoint x="1462" y="907" />
                <mxPoint x="1538" y="907" />
                <mxPoint x="1759" y="907" />
                <mxPoint x="1999" y="907" />
                <mxPoint x="2095" y="907" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Persist COPY output&#xa;and recover missing audit" mermaidId="e:A2-&gt;INGEST#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.49;entryX=0;entryY=0.68;" mermaidBaseValue="Persist COPY output&#xa;and recover missing audit" id="jp92ROYD0dAUnnjtoZbk-27">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-5" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.49;entryX=0;entryY=0.68;" target="jp92ROYD0dAUnnjtoZbk-13">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="824" y="989" />
                <mxPoint x="980" y="989" />
                <mxPoint x="1136" y="989" />
                <mxPoint x="1299" y="989" />
                <mxPoint x="1462" y="989" />
                <mxPoint x="1538" y="989" />
                <mxPoint x="1759" y="989" />
                <mxPoint x="1999" y="989" />
                <mxPoint x="2095" y="989" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Execute dbt models" mermaidId="e:A3-&gt;CLASSIFY#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.86;exitY=0;entryX=0.07;entryY=1;" mermaidBaseValue="Execute dbt models" id="jp92ROYD0dAUnnjtoZbk-28">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-6" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.86;exitY=0;entryX=0.07;entryY=1;" target="jp92ROYD0dAUnnjtoZbk-14">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1136" y="509" />
                <mxPoint x="1299" y="509" />
                <mxPoint x="1462" y="509" />
                <mxPoint x="1538" y="509" />
                <mxPoint x="1759" y="509" />
                <mxPoint x="1999" y="509" />
                <mxPoint x="2095" y="509" />
                <mxPoint x="2236" y="509" />
                <mxPoint x="2411" y="509" />
                <mxPoint x="2569" y="509" />
                <mxPoint x="2693" y="509" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Build" mermaidId="e:A3-&gt;FACTS#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.56;exitY=1;entryX=0.35;entryY=1;" mermaidBaseValue="Build" id="jp92ROYD0dAUnnjtoZbk-29">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-6" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.56;exitY=1;entryX=0.35;entryY=1;" target="jp92ROYD0dAUnnjtoZbk-18">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1136" y="1057" />
                <mxPoint x="1299" y="1057" />
                <mxPoint x="1462" y="1057" />
                <mxPoint x="1538" y="1057" />
                <mxPoint x="1759" y="1057" />
                <mxPoint x="1999" y="1057" />
                <mxPoint x="2095" y="1057" />
                <mxPoint x="2236" y="1057" />
                <mxPoint x="2411" y="1057" />
                <mxPoint x="2569" y="1057" />
                <mxPoint x="2693" y="1057" />
                <mxPoint x="2884" y="1057" />
                <mxPoint x="3149" y="1057" />
                <mxPoint x="3359" y="1057" />
                <mxPoint x="3495" y="1057" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Build" mermaidId="e:A3-&gt;SCD#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.84;" mermaidBaseValue="Build" id="jp92ROYD0dAUnnjtoZbk-30">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-6" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.84;" target="jp92ROYD0dAUnnjtoZbk-20">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1136" y="201" />
                <mxPoint x="1299" y="201" />
                <mxPoint x="1462" y="201" />
                <mxPoint x="1538" y="163" />
                <mxPoint x="1759" y="163" />
                <mxPoint x="1999" y="163" />
                <mxPoint x="2095" y="163" />
                <mxPoint x="2236" y="163" />
                <mxPoint x="2411" y="163" />
                <mxPoint x="2569" y="163" />
                <mxPoint x="2693" y="163" />
                <mxPoint x="2884" y="163" />
                <mxPoint x="3149" y="163" />
                <mxPoint x="3359" y="163" />
                <mxPoint x="3495" y="163" />
                <mxPoint x="3668" y="163" />
                <mxPoint x="3841" y="163" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Read manifest" mermaidId="e:A4-&gt;S3#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.58;exitY=0;entryX=0;entryY=0.32;" mermaidBaseValue="Read manifest" id="jp92ROYD0dAUnnjtoZbk-31">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.58;exitY=0;entryX=0;entryY=0.32;" target="jp92ROYD0dAUnnjtoZbk-23">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="330" />
                <mxPoint x="1538" y="324" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Read per-file outcomes" mermaidId="e:A4-&gt;INGEST#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.59;exitY=1;entryX=0;entryY=0.33;" mermaidBaseValue="Read per-file outcomes" id="jp92ROYD0dAUnnjtoZbk-32">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.59;exitY=1;entryX=0;entryY=0.33;" target="jp92ROYD0dAUnnjtoZbk-13">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="936" />
                <mxPoint x="1538" y="936" />
                <mxPoint x="1759" y="936" />
                <mxPoint x="1999" y="936" />
                <mxPoint x="2095" y="936" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Reconcile" mermaidId="e:A4-&gt;BRONZE#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.61;exitY=0;entryX=0;entryY=0.69;" mermaidBaseValue="Reconcile" id="jp92ROYD0dAUnnjtoZbk-33">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.61;exitY=0;entryX=0;entryY=0.69;" target="jp92ROYD0dAUnnjtoZbk-12">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="437" />
                <mxPoint x="1538" y="437" />
                <mxPoint x="1759" y="437" />
                <mxPoint x="1999" y="437" />
                <mxPoint x="2095" y="437" />
                <mxPoint x="2236" y="437" />
                <mxPoint x="2411" y="437" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Reconcile" mermaidId="e:A4-&gt;SILVER#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.58;" mermaidBaseValue="Reconcile" id="jp92ROYD0dAUnnjtoZbk-34">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.57;exitY=0;entryX=0;entryY=0.58;" target="jp92ROYD0dAUnnjtoZbk-15">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="267" />
                <mxPoint x="1538" y="257" />
                <mxPoint x="1759" y="257" />
                <mxPoint x="1999" y="257" />
                <mxPoint x="2095" y="257" />
                <mxPoint x="2236" y="257" />
                <mxPoint x="2411" y="257" />
                <mxPoint x="2569" y="257" />
                <mxPoint x="2693" y="257" />
                <mxPoint x="2884" y="257" />
                <mxPoint x="3149" y="257" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Reconcile" mermaidId="e:A4-&gt;DUPES#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.92;entryX=0;entryY=0.59;" mermaidBaseValue="Reconcile" id="jp92ROYD0dAUnnjtoZbk-35">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.92;entryX=0;entryY=0.59;" target="jp92ROYD0dAUnnjtoZbk-16">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="690" />
                <mxPoint x="1538" y="690" />
                <mxPoint x="1759" y="690" />
                <mxPoint x="1999" y="690" />
                <mxPoint x="2095" y="690" />
                <mxPoint x="2236" y="690" />
                <mxPoint x="2411" y="690" />
                <mxPoint x="2569" y="690" />
                <mxPoint x="2693" y="690" />
                <mxPoint x="2884" y="690" />
                <mxPoint x="3149" y="690" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Reconcile" mermaidId="e:A4-&gt;QUAR#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.89;exitY=0;entryX=0.14;entryY=1;" mermaidBaseValue="Reconcile" id="jp92ROYD0dAUnnjtoZbk-36">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.89;exitY=0;entryX=0.14;entryY=1;" target="jp92ROYD0dAUnnjtoZbk-17">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="586" />
                <mxPoint x="1538" y="586" />
                <mxPoint x="1759" y="586" />
                <mxPoint x="1999" y="586" />
                <mxPoint x="2095" y="586" />
                <mxPoint x="2236" y="586" />
                <mxPoint x="2411" y="586" />
                <mxPoint x="2569" y="586" />
                <mxPoint x="2693" y="586" />
                <mxPoint x="2884" y="586" />
                <mxPoint x="3149" y="586" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Record SUCCEEDED" mermaidId="e:A4-&gt;LOG#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.7;exitY=1;entryX=0;entryY=0.38;" mermaidBaseValue="Record SUCCEEDED" id="jp92ROYD0dAUnnjtoZbk-37">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-7" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.7;exitY=1;entryX=0;entryY=0.38;" target="jp92ROYD0dAUnnjtoZbk-21">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="771" />
                <mxPoint x="1538" y="771" />
                <mxPoint x="1759" y="771" />
                <mxPoint x="1999" y="771" />
                <mxPoint x="2095" y="771" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="Record FAILED" mermaidId="e:FAIL-&gt;LOG#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.99;exitY=0;entryX=0;entryY=0.16;" mermaidBaseValue="Record FAILED" id="jp92ROYD0dAUnnjtoZbk-38">
          <mxCell edge="1" parent="5HyXOkEGfYyjF9L4fgle-0" source="jp92ROYD0dAUnnjtoZbk-9" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.99;exitY=0;entryX=0;entryY=0.16;" target="jp92ROYD0dAUnnjtoZbk-21">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1462" y="732" />
                <mxPoint x="1538" y="732" />
                <mxPoint x="1759" y="732" />
                <mxPoint x="1999" y="732" />
                <mxPoint x="2095" y="732" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>

```

Airflow is the control plane: it determines the order of work and handles retries and failure callbacks. Snowflake is the data plane: it stores raw, validated, quarantined, and business-ready data.

## Main data products

The project README describes these analytical outputs:

| Data product | Grain / purpose | Important fields |
|---|---|---|
| `dim_users_scd` | User attribute history | `user_id`, `plan`, `region`, `segment`, `valid_from`, `valid_to`, `is_current` |
| `fct_daily_metrics` | Daily product activity | `metric_date`, `dau`, `total_events_count`, `new_users_count` |
| `agg_user_activity` | User-level activity summary | `user_id`, `first_seen_date`, `last_seen_date`, `total_events_count`, `active_days_count`, `unique_features_used_count` |
| `fct_feature_usage_daily` | Daily feature adoption | `feature_name`, `usage_date`, `daily_usage_count`, `daily_unique_users_count` |

The physical Snowflake objects shown in the architecture include `BRONZE.RAW_EVENTS`, `SILVER.STG_EVENTS`, `SILVER.DUPLICATE_EVENTS`, `QUARANTINE.ERROR_EVENTS`, `GOLD.DIM_USERS_SCD2`, and Gold fact/aggregate objects.

## Event contract

Events are represented as one JSON object per line. The published example has this shape:

```json
{"event_id":"evt_b005_evo_0867","user_id":"u_2317","event_ts":"2024-01-12T12:36:55Z","event_name":"feature_used","plan":"premium","region":"GB-LND","user_segment":"individual","properties":{"feature_name":"analytics_dashboard","latency_ms":106,"ui_variant":"dark_v2"},"app_version":"2.3.0-beta","device_type":"android","schema_version":"2.0"}
```
The batch manifest identifies the batch and its file-level record count using `batch_id`, `file`, and `record_count`. Keep event files immutable after publishing; publish a new batch rather than editing an already-landed file.

## Repository responsibilities

| Directory | Responsibility | Component documentation |
|---|---|---|
| `dags/` | Airflow workflow orchestration | [`dags/README.md`](dags/README.md) |
| `data/` | Event data and batch input contract | [`data/README.md`](data/README.md) |
| `dbt/` | Validation, deduplication, SCD2, facts, aggregates, and tests | [`dbt/README.md`](dbt/README.md) |
| `scripts/` | Supporting operational scripts | [`scripts/README.md`](scripts/README.md) |
| `src/saas_product_usage_analytics_pipeline/` | Reusable Python application package | [`src/saas_product_usage_analytics_pipeline/README.md`](src/saas_product_usage_analytics_pipeline/README.md) |
| `logs/` | Runtime log output | Not a source-code responsibility; keep generated logs out of version control unless there is a specific audit requirement. |

## Operational behavior

- The Airflow workflow initializes a run-log record with a `STARTED` status.
- It waits for a batch manifest before loading the files listed in that manifest.
- Snowflake ingestion uses `COPY INTO` without `FORCE`; the published architecture also specifies `ON_ERROR = CONTINUE`.
- The workflow runs `dbt build` to execute models and tests.
- Reconciliation compares the manifest and ingestion outcomes with counts in the Bronze, Silver, duplicate, and quarantine layers.
- A successful reconciliation records `SUCCEEDED`. If the DAG ultimately fails after retries, the DAG-level failure callback records `FAILED`.

## Documentation and implementation notes

The component READMEs explain the responsibility and the contracts visible in the repository's published architecture. Before treating this documentation as a runbook, verify exact filenames, environment-variable names, schedules, cloud resource identifiers, and command-line arguments against the implementation and deployment environment. Do not put credentials, access keys, tokens, or private keys in Git.

## Verified Snowflake Capabilities

The pipeline is engineered and verified on Snowflake (`SAAS_ANALYTICS`) to handle real-world ingestion faults, schema drift, and historical state corrections without silent data loss or metric corruption.

* **Two-Tier Fault Quarantine:**
  * **Tier 1 — Structural Ingestion Rejects (`OPS.INGEST_REJECTS`):** Validates every NDJSON line before Bronze load. Non-object JSON roots, `U+0000` NUL bytes, malformed JSON syntax, and invalid UTF-8 byte sequences (`0xff`) are quarantined at the row level without aborting valid rows in the same file. Invalid UTF-8 rows are preserved losslessly with a `base64:` prefix.
  * **Tier 2 — Semantic & Conflict Quarantine (`SILVER.DUPLICATE_EVENTS`, `SILVER.ERROR_EVENTS`):** Enforces typed field contracts, explicit timezone offsets, and allowed enum values in dbt. Exact business duplicates are separated into `SILVER.DUPLICATE_EVENTS`, while conflicting `event_id` payloads (within or across batches) and contract violations are quarantined to `SILVER.ERROR_EVENTS` with zero leakage to Gold facts.
* **Late-Arriving Events & SCD Type 2 Integrity (`GOLD.DIM_USERS_SCD`):** Reconstructs user attribute history (`plan`, `region`, `user_segment`) across backdated batches using `TIMESTAMP_TZ(9)` windowing (`LAG`/`LEAD`). Conflicting state changes at identical timestamps are isolated in `INTERMEDIATE.INT_USER_STATE_AMBIGUITIES` and flagged via `HAS_AMBIGUOUS_GAP`, enforcing zero overlapping intervals, zero inverted windows, and at most one `IS_CURRENT = TRUE` row per user.
* **Non-Breaking Schema Evolution:** Raw payloads land in `RAW.RAW_EVENTS.PAYLOAD` (`VARIANT`), allowing additive schema fields (e.g., `app_version`, `device_type`, `schema_version = "2.0"`) to pass through Bronze into Silver intact without breaking downstream SQL contracts.
* **Code-Enforced Replay Idempotency & Auditability:** Because Snowflake does not enforce `PRIMARY KEY`, `UNIQUE`, or `FOREIGN KEY` constraints at write time, idempotency is enforced in application logic via `OPS.INGESTION_AUDIT` and `OPS.RUN_LOG`. Re-triggering an already-loaded batch skips previously loaded S3 objects (`FILES_SKIPPED = 1`, `0` duplicate Bronze inserts), and failed DAG runs close cleanly as `FAILED` with zero orphaned `STARTED` records.
* **Snowflake Cost & Ordering Optimization:** Operational and Bronze tables (`OPS.*`, `RAW.RAW_EVENTS`) use permanent tables with `AUTOINCREMENT ... ORDER` to guarantee monotonic `RAW_EVENT_ID` tie-breaking for canonical deduplication. All 13 rebuildable dbt models across `STAGING`, `INTERMEDIATE`, `SILVER`, `GOLD`, and `METRICS` are materialized as `TRANSIENT` tables to eliminate Fail-safe storage overhead.

---

## Validation Results & Performance Benchmarks

All edge-case and scale scenarios were executed end-to-end through Airflow 3 into Snowflake (`X-SMALL` warehouse) and verified against strict layer conservation equations (`RAW.RAW_EVENTS = VALID_EVENTS + DUPLICATE_EVENTS + ERROR_EVENTS`, `UNCLASSIFIED_RECORD_COUNT = 0`).

### Verified Snowflake Test Matrix

| Batch | Scenario | Input Rows | Verified Routing & Integrity Outcome | Wall Time (`OPS.RUN_LOG`) |
| :--- | :--- | :---: | :--- | :---: |
| **B00** | Initial smoke test & replay idempotency | `15` | `13` Valid, `1` Duplicate, `1` Error; replay skipped loaded S3 object (`FILES_SKIPPED = 1`, `0` duplicate rows) | `53s` |
| **B03** | Deduplication & conflicting `event_id`s | `5,000` | `3,800` Valid, `1,000` Business Duplicates, `200` Conflicting `event_id`s quarantined (`0` leaked to Gold) | `67s` |
| **B04** | Late-arriving data & SCD2 history | `5,000` | Backdated dates (`2023-12-30` to `2024-01-11`); cross-batch conflict detection; `18` ambiguous gaps flagged; `0` overlapping or inverted SCD2 windows | `62s` |
| **B05** | Additive schema evolution & semantic errors | `5,000` | `4,000` Valid (`2,000` v2.0 rows retaining extra keys in `VARIANT`); `1,000` Semantic Errors across `19` distinct rule combinations | `68s` |
| **B06a** | Structural & NUL-byte rejects | `5,000` | `4,500` Bronze rows; `500` `OPS.INGEST_REJECTS` (`150` non-object JSON, `150` `U+0000` NUL bytes, `200` malformed JSON) | `65s` |
| **B06b** | Invalid UTF-8 byte preservation | `100` | `99` Bronze rows; `1` `OPS.INGEST_REJECTS` (row `10` invalid `0xff` byte stored losslessly with `base64:` prefix) | `76s` |
| **B10** | 1M-row scale benchmark (`271 MB`) | `1,000,000` | `1,000,000` Valid unique events; `5,000` DAU (`4,450` new users on `2024-01-17`); `100%` reconciliation pass | `680s` (`11m 20s`) |

**Cumulative Verified Snowflake State (Post-B10):**
* `RAW.RAW_EVENTS`: `1,019,614` rows | `OPS.INGEST_REJECTS`: `501` rows
* `SILVER.VALID_EVENTS`: `1,016,712` | `SILVER.DUPLICATE_EVENTS`: `1,401` | `SILVER.ERROR_EVENTS`: `1,501` (`0` unclassified)
* `GOLD.FCT_EVENTS`: `1,016,712` | `GOLD.DIM_USERS_SCD`: `7,904` rows (`5,000` current users, `0` window violations)

### Cross-Warehouse 1M-Row Benchmark (PostgreSQL vs. Snowflake)

| Metric | PostgreSQL (Local Docker) | Snowflake (`X-SMALL`) | Comparison |
| :--- | :---: | :---: | :--- |
| **Batch Input** | `1,000,000` rows (`271 MB` NDJSON) | `1,000,000` rows (`271 MB` NDJSON) | Identical file |
| **End-to-End DAG Runtime** | `894.5s` (`14m 55s`) | `680.0s` (`11m 20s`) | **24% faster (`-214.5s`)** |
| **Reconciliation & Contract Parity** | `100%` pass (`0` unclassified) | `100%` pass (`0` unclassified) | Full parity |

---

## Known Limitations & Production Upgrade Path

While the pipeline achieves full contract parity across PostgreSQL and Snowflake, benchmarking the `1M`-row (`271 MB`) batch exposed specific architectural trade-offs that would be addressed before scaling to `10M+` rows/day in production:

| Current Limitation | Root Cause & Measured Impact | Production Upgrade Path |
| :--- | :--- | :--- |
| **1M-row ingestion latency (`680s` / `11m 20s`)** | To preserve identical byte-level reject semantics with PostgreSQL (specifically Base64 preservation of invalid UTF-8 and `U+0000` NUL bytes in `OPS.INGEST_REJECTS`), the Airflow worker currently downloads files from S3 in Python, validates every line client-side, and stages/inserts into Snowflake. | Replace client-side Python ingestion with a Snowflake **AWS Storage Integration + S3 External Stage** and server-side **`COPY INTO RAW.RAW_EVENTS ... ON_ERROR = CONTINUE`**, followed by **`TABLE(VALIDATE(RAW.RAW_EVENTS, JOB_ID => '_last'))`** to persist structural rejections into `OPS.INGEST_REJECTS`. Expected load time for `271 MB`: ~15–30 seconds. |
| **Full-refresh dbt transformations** | All 13 dbt models currently rebuild via `CREATE OR REPLACE TRANSIENT TABLE`. At `1M` rows this remains manageable, but full recomputation of `INT_EVENT_CLASSIFICATION` and `DIM_USERS_SCD` scales linearly with total warehouse history. | Convert `STG_EVENTS`, `INT_EVENT_CLASSIFICATION`, `VALID_EVENTS`, and `FCT_EVENTS` to **incremental** models partitioned/clustered by `event_date_utc` / `batch_id`, and rebuild SCD2 partitions only for `user_id`s touched in the incoming batch. Explicitly cast bounded `CTAS` columns (e.g., `USER_STATE_STATUS`, `STATE_CHANGE_TYPE`) to unbounded `VARCHAR` prior to enabling incremental merges. |
| **Unenforced relational constraints on Snowflake** | Snowflake accepts `PRIMARY KEY`, `UNIQUE`, and `FOREIGN KEY` DDL syntax as metadata only; only `NOT NULL` is enforced at write time. | Retain application-level `OPS.INGESTION_AUDIT` gating, adopt transactional `MERGE` patterns for incremental loads, and enforce uniqueness/referential integrity via blocking `dbt test` and `A4` reconciliation gates. |
| **Airflow XCom manifest payload ceiling** | Passing full file lists between tasks constrains large multi-file manifests. | Pass only the S3 manifest URI (`s3://.../manifest.json`) and `batch_id` through XCom, letting downstream tasks stream manifest entries directly from S3. |