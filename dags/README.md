# Airflow DAG — SaaS Product Usage Analytics Ingestion

This document describes the Airflow DAG present in this location. It is intentionally limited to behavior visible in that implementation. it does not assume functionality from other parts of the repository.

## 1. Purpose

The DAG orchestrates a manifest-driven ingestion and analytics workflow for SaaS product-usage events. It coordinates the existing ingestion script, runs the existing dbt project, records execution state in Snowflake, and performs final reconciliation checks before declaring the run successful.

The DAG is an **orchestration layer**, not the ingestion engine itself. It does not reimplement S3 manifest parsing, file validation, Snowflake ingestion, or the ingestion audit logic. Those responsibilities remain in the child ingestion script invoked by task `a2_execute_ingestion`.

The implemented sequence is:

```text
A0 -> A1 -> A2 -> A2.1 -> A3 -> A4
```

| Stage | Airflow task ID | Main responsibility |
|---|---|---|
| A0 | `a0_execution_gate` | Validate run identity and use `OPS.RUN_LOG` as an idempotent execution gate. |
| A1 | `a1_wait_for_manifest` | Wait for the expected manifest object to exist in S3. |
| A2 | `a2_execute_ingestion` | Invoke the existing ingestion script as a bounded subprocess and return its JSON summary. |
| A2.1 | `a2_1_validate_ingestion_summary` | Validate the complete A2 summary and persist invocation counters to `OPS.RUN_LOG`. |
| A3 | `a3_run_dbt_build` | Execute `dbt build` for the existing dbt project. |
| A4 | `a4_reconcile_and_mark_success` | Reconcile manifest files and source-row destinations, validate Bronze-to-dbt integrity, then mark the current run successful. |

## 2. High-level architecture

```drawio
<mxfile>
  <diagram id="uxbY04VkE_qyQNECTOga" name="Page-1">
    <mxGraphModel dx="2" dy="1" grid="0" gridSize="10" guides="1" tooltips="0" connect="0" arrows="0" fold="0" page="0" pageScale="1" pageWidth="850" pageHeight="1100" math="0" shadow="0">
      <root>
        <mxCell id="WB3Y3XabmkKYZ9QDEJ9t-0" />
        <mxCell id="WB3Y3XabmkKYZ9QDEJ9t-1" parent="WB3Y3XabmkKYZ9QDEJ9t-0" />
        <UserObject label="" mermaidData="{&#xa;  &quot;data&quot;: &quot;flowchart TD\n    U[Manual/API trigger with batch_id] --&gt; A0[A0: execution gate]\n    A0 --&gt;|RUN_LOG is STARTED| A1[A1: wait for S3 manifest]\n    A1 --&gt; A2[A2: execute ingestion script]\n    A2 --&gt;|JSON summary through XCom| A21[A2.1: validate summary and update RUN_LOG]\n    A21 --&gt; A3[A3: dbt build]\n    A3 --&gt; A4[A4: reconcile and mark success]\n    A0 -. already SUCCEEDED .-&gt; SKIP[Short-circuit downstream tasks]\n    A0 -. already FAILED / invalid .-&gt; FAIL[Fail the run]\n    A4 --&gt;|All checks pass| DONE[RUN_LOG = SUCCEEDED]\n    A0 -. failure callback on task failure .-&gt; LOGFAIL[Best-effort RUN_LOG = FAILED]&quot;,&#xa;  &quot;config&quot;: null&#xa;}" id="zWBdpZHdMkCAfcI8STrL-0">
          <mxCell connectable="0" parent="WB3Y3XabmkKYZ9QDEJ9t-1" style="group;transparentBounds=1;editIcon=1;lockedGroup=0;groupPadding=10;" vertex="1">
            <mxGeometry as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Manual/API trigger with batch_id" mermaidId="n:U" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Manual/API trigger with batch_id" id="WB3Y3XabmkKYZ9QDEJ9t-2">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="298" x="495" y="10" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A0: execution gate" mermaidId="n:A0" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A0: execution gate" id="WB3Y3XabmkKYZ9QDEJ9t-3">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="195" x="546" y="114" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A1: wait for S3 manifest" mermaidId="n:A1" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A1: wait for S3 manifest" id="WB3Y3XabmkKYZ9QDEJ9t-4">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="233" x="88" y="237" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A2: execute ingestion script" mermaidId="n:A2" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A2: execute ingestion script" id="WB3Y3XabmkKYZ9QDEJ9t-5">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="261" x="74" y="341" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A2.1: validate summary and update RUN_LOG" mermaidId="n:A21" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A2.1: validate summary and update RUN_LOG" id="WB3Y3XabmkKYZ9QDEJ9t-6">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="388" x="10" y="464" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A3: dbt build" mermaidId="n:A3" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A3: dbt build" id="WB3Y3XabmkKYZ9QDEJ9t-7">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="153" x="128" y="568" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="A4: reconcile and mark success" mermaidId="n:A4" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="A4: reconcile and mark success" id="WB3Y3XabmkKYZ9QDEJ9t-8">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="284" x="62" y="672" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Short-circuit downstream tasks" mermaidId="n:SKIP" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Short-circuit downstream tasks" id="WB3Y3XabmkKYZ9QDEJ9t-9">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="283" x="371" y="237" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Fail the run" mermaidId="n:FAIL" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Fail the run" id="WB3Y3XabmkKYZ9QDEJ9t-10">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="143" x="704" y="237" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="RUN_LOG = SUCCEEDED" mermaidId="n:DONE" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="RUN_LOG = SUCCEEDED" id="WB3Y3XabmkKYZ9QDEJ9t-11">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="229" x="90" y="795" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="Best-effort RUN_LOG = FAILED" mermaidId="n:LOGFAIL" mermaidBaseStyle="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" mermaidBaseValue="Best-effort RUN_LOG = FAILED" id="WB3Y3XabmkKYZ9QDEJ9t-12">
          <mxCell parent="zWBdpZHdMkCAfcI8STrL-0" style="html=1;whiteSpace=wrap;strokeWidth=1;fillColor=light-dark(#ECECFF,#1f2020);strokeColor=light-dark(#9370DB,#cccccc);fontColor=light-dark(#333333,#cccccc);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontSize=16;" vertex="1">
            <mxGeometry height="54" width="276" x="897" y="237" as="geometry" />
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:U-&gt;A0#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="WB3Y3XabmkKYZ9QDEJ9t-13">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-2" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-3">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="RUN_LOG is STARTED" mermaidId="e:A0-&gt;A1#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.76;entryX=0.5;entryY=0;" mermaidBaseValue="RUN_LOG is STARTED" id="WB3Y3XabmkKYZ9QDEJ9t-14">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-3" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0;exitY=0.76;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-4">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="204" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A1-&gt;A2#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="WB3Y3XabmkKYZ9QDEJ9t-15">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-4" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-5">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="JSON summary through XCom" mermaidId="e:A2-&gt;A21#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="JSON summary through XCom" id="WB3Y3XabmkKYZ9QDEJ9t-16">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-5" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-6">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A21-&gt;A3#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="WB3Y3XabmkKYZ9QDEJ9t-17">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-6" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-7">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="" mermaidId="e:A3-&gt;A4#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="" id="WB3Y3XabmkKYZ9QDEJ9t-18">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-7" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-8">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="already SUCCEEDED" mermaidId="e:A0-&gt;SKIP#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.21;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="already SUCCEEDED" id="WB3Y3XabmkKYZ9QDEJ9t-19">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-3" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.21;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-9">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="512" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="already FAILED / invalid" mermaidId="e:A0-&gt;FAIL#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.79;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="already FAILED / invalid" id="WB3Y3XabmkKYZ9QDEJ9t-20">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-3" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.79;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-10">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="775" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="All checks pass" mermaidId="e:A4-&gt;DONE#0" mermaidBaseStyle="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" mermaidBaseValue="All checks pass" id="WB3Y3XabmkKYZ9QDEJ9t-21">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-8" style="curved=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=0.5;exitY=1;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-11">
            <mxGeometry relative="1" as="geometry">
              <Array as="points" />
            </mxGeometry>
          </mxCell>
        </UserObject>
        <UserObject label="failure callback on task failure" mermaidId="e:A0-&gt;LOGFAIL#0" mermaidBaseStyle="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.78;entryX=0.5;entryY=0;" mermaidBaseValue="failure callback on task failure" id="WB3Y3XabmkKYZ9QDEJ9t-22">
          <mxCell edge="1" parent="zWBdpZHdMkCAfcI8STrL-0" source="WB3Y3XabmkKYZ9QDEJ9t-3" style="curved=1;dashed=1;dashPattern=2 3;fixDash=1;startArrow=none;endArrow=block;endSize=7;strokeColor=light-dark(#333333,#cccccc);html=1;fontSize=16;labelBackgroundColor=light-dark(#E8E8E88D,#2a2a2a8D);fontFamily=Trebuchet MS,Verdana,Arial,sans-serif;fontColor=light-dark(#333333,#cccccc);exitX=1;exitY=0.78;entryX=0.5;entryY=0;" target="WB3Y3XabmkKYZ9QDEJ9t-12">
            <mxGeometry relative="1" as="geometry">
              <Array as="points">
                <mxPoint x="1035" y="203" />
              </Array>
            </mxGeometry>
          </mxCell>
        </UserObject>
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>

```

### Systems involved

- **Apache Airflow** schedules and sequences the tasks, applies retries and task deadlines, and carries the A2 summary to downstream tasks through XCom.
- **Amazon S3** stores the manifest object checked by A1. The manifest bucket is taken from trusted deployment configuration, not from an arbitrary trigger override.
- **The existing ingestion script** is launched by A2. It owns the detailed ingestion implementation.
- **Snowflake** stores orchestration state in `OPS.RUN_LOG`, ingestion audit records in `OPS.INGESTION_AUDIT`, raw records in `RAW.RAW_EVENTS`, structural rejects in `OPS.INGEST_REJECTS`, and dbt reconciliation results in `INTERMEDIATE.INT_BATCH_RECONCILIATION`.
- **dbt** builds the existing analytics project. Its executable is expected to be in a dedicated virtual environment separate from Airflow's Python environment.

## 3. DAG configuration

| Setting | Implemented value | Meaning |
|---|---|---|
| DAG ID | `saas_product_usage_analytics_ingestion` | Stable Airflow identifier. |
| Description | `Manifest-driven SaaS product analytics ingestion orchestration` | Airflow UI description. |
| Start date | `2026-01-01 00:00:00 UTC` | DAG start date. |
| Schedule | `None` | No automatic schedule is configured; runs are triggered manually or through an external Airflow API/client. |
| Catchup | `False` | Airflow does not create historical scheduled runs. |
| Maximum active runs | `1` | At most one run of this DAG is active at a time. |
| Owner | `data-engineering` | Default task owner metadata. |
| `depends_on_past` | `False` | A run does not require the corresponding task from the previous DAG run to have succeeded. |
| Tags | `saas`, `product-analytics`, `ingestion` | Airflow UI filtering tags. |

### Trigger parameter

The DAG exposes one Airflow Param:

| Parameter | Type | Validation | Purpose |
|---|---|---|---|
| `batch_id` | string | 1–128 characters; must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$` | Identifies the batch and determines the S3 manifest key. |

The normal trigger workflow is:

1. Open the DAG in Airflow and trigger it.
2. Supply the `batch_id` shown in the producer's manifest.
3. Airflow derives the manifest location as `manifests/<batch_id>.json` in the configured trusted bucket.
4. Monitor the tasks in their dependency order.

The `batch_id` can also be read from `dag_run.conf` as a backward-compatible fallback when it is not present in the task's `params`. The code does not ask the user to provide a bucket or manifest key.

## 4. Run identity and controlled replay rules

The shared function `validate_dag_run_configuration()` is called by A0 and again at the A2 task boundary. It returns the validated `batch_id`, trusted manifest bucket, derived manifest key, and Airflow run ID.

### Batch validation

- `batch_id` must be a non-empty string.
- Leading and trailing whitespace is removed before validation.
- Only letters, digits, period (`.`), underscore (`_`), and hyphen (`-`) are accepted.
- The first character must be alphanumeric.
- The identifier is limited to 128 characters.
- Path separators and spaces are rejected.

### Trusted manifest identity

The bucket is resolved from `AIRFLOW_ALLOWED_MANIFEST_BUCKET`. The object key is always derived as:

```text
manifests/<batch_id>.json
```

For backward compatibility, the code checks `manifest_bucket` and `manifest_key` if they are present in `dag_run.conf`; they must exactly match the trusted bucket and derived key. User-supplied values cannot override the deployment configuration.

### Normal runs and replays

The code accepts these run identity patterns:

- Normal convention: `batch__<batch_id>`; replay metadata must not be present.
- Normal Airflow UI run: Airflow-generated IDs beginning with `manual__`; replay metadata must not be present.
- Controlled replay: the run ID must be exactly `batch__<batch_id>__replay__<replay_id>`, and `dag_run.conf` must include a valid `replay_id` and a non-empty `replay_reason`.

The `replay_id` uses the same path-safe identifier pattern. A previously `FAILED` RUN_LOG execution is not reopened by A0. Recovery is expected to use a new, separately authorized replay run with a distinct run identity and an audit reason.

## 5. Task-by-task implementation

### A0 — `a0_execution_gate`

**Operator:** `ShortCircuitOperator`  
**Callable:** `execution_gate()`  
**Snowflake object:** `OPS.RUN_LOG`

A0 is the execution-control gate. It validates the run identity, connects to Snowflake, and opens a transaction. It then performs a `MERGE` into `OPS.RUN_LOG`, inserting a row only when the `(dag_id, dag_run_id)` identity does not already exist. A new row is initialized with:

- the DAG ID and DAG run ID;
- the validated batch ID;
- `status = 'STARTED'`;
- `started_at = CURRENT_TIMESTAMP()`.

It reads the persisted row back and checks that exactly one row exists, that the stored execution identity matches, and that the stored batch ID does not conflict with the supplied batch ID.

| Existing RUN_LOG state | A0 behavior |
|---|---|
| `STARTED` | Returns `True`; downstream tasks may proceed. |
| `SUCCEEDED` | Returns `False`; the ShortCircuitOperator skips downstream tasks. This prevents reprocessing an already-successful execution with the same DAG run identity. |
| `FAILED` | Raises `AirflowFailException`; recovery requires a new separately authorized replay run. |
| Missing, duplicated, mismatched, or unsupported state | Fails the task. |

A0 retries twice with a 30-second delay. Credential/configuration validation failures and explicit `AirflowFailException` conditions are non-retryable. Snowflake connector/database errors are wrapped as `AirflowException`, which allows the configured retries to apply.

### A1 — `a1_wait_for_manifest`

**Operator:** `S3KeySensor`  
**AWS connection:** `aws_default`

A1 waits for the manifest object corresponding to the requested batch:

```text
s3://<AIRFLOW_ALLOWED_MANIFEST_BUCKET>/manifests/<batch_id>.json
```

Implementation settings:

| Setting | Value |
|---|---:|
| `aws_conn_id` | `aws_default` |
| `bucket_name` | `AIRFLOW_ALLOWED_MANIFEST_BUCKET` |
| `bucket_key` | `{{ 'manifests/' ~ params['batch_id'] ~ '.json' }}` |
| Deferrable | `True` |
| Poke interval | 15 seconds |
| Sensor timeout | 300 seconds (5 minutes) |
| Retries | 0 |

This sensor checks object availability. It does not parse or validate the manifest contents; that work belongs to the ingestion implementation invoked by A2. The bucket value is read from the environment while the DAG is constructed, so it must be available to the DAG processor as well as the task runtime.

### A2 — `a2_execute_ingestion`

**Operator:** `PythonOperator`  
**Callable:** `run_ingestion()`  
**Child process:** existing `ingestion_S3-SF.py` script (default path)

A2 validates the batch identity again at the execution boundary and verifies that the worker's `S3_BUCKET` exactly matches `AIRFLOW_ALLOWED_MANIFEST_BUCKET`. It then reads `INGESTION_TIMEOUT_SECONDS` from the worker environment and requires it to be a positive integer shorter than the outer Airflow A2 execution timeout.

The script path is read from `INGESTION_SCRIPT_PATH`; the default is:

```text
/opt/airflow/scripts/ingestion/ingestion_S3-SF.py
```

A2 invokes the script using the current Python interpreter (`sys.executable`) and passes these arguments:

```text
--batch-id <batch_id>
--manifest-bucket <trusted_bucket>
--manifest-key manifests/<batch_id>.json
--execution-mode airflow
```

The process is launched with `shell=False`, `stdin=DEVNULL`, and the working directory `/opt/airflow`. Standard output and standard error are captured separately. Standard output is reserved for the JSON summary; standard-error lines are forwarded to the Airflow task logger with an `[ingestion]` prefix. The child process is expected to emit one valid JSON object on standard output when it exits successfully.

#### A2 exit-code policy

| Child exit condition | DAG interpretation | Retry behavior |
|---|---|---|
| Exit code `0` and valid JSON object | Successful ingestion; return summary through XCom. | No retry needed. |
| Exit code `0`, but stdout is not a valid JSON object | Invalid child-process output contract. | Non-retryable (`AirflowFailException`). |
| Exit code `1` | Recognized transient infrastructure failure. | Retryable (`AirflowException`); bounded by the task's configured retries. |
| Exit code `2` or `3` | Non-retryable ingestion failure. | No retry. |
| Negative exit code / signal termination | Signal termination; log signal name where available. | Non-retryable by default. |
| Any other exit code | Unexpected process result. | Non-retryable. |
| Subprocess timeout | Ingestion exceeded its worker-side deadline. | Raised as `AirflowException`, so the configured bounded retries can apply. |
| Script missing or process cannot start | Deployment/runtime problem. | Non-retryable (`AirflowFailException`). |

The Python wrapper uses `subprocess.run()` with captured pipes and a timeout. It does not use a shell command string. Successful stdout is parsed as JSON and returned by the Python callable. `show_return_value_in_logs=False` prevents Airflow from printing the returned summary in the task log.

### A2.1 — `a2_1_validate_ingestion_summary`

**Operator:** `PythonOperator`  
**Callable:** `validate_and_update_run_log()`  
**Input:** A2's `return_value` XCom  
**Snowflake object:** `OPS.RUN_LOG`

A2.1 treats the child-process JSON as a data contract, not as trusted counters. It pulls the summary from task `a2_execute_ingestion`, validates it completely, checks the RUN_LOG schema, and only then updates the current `STARTED` RUN_LOG row.

#### Summary structure and checks

The summary must be a JSON object containing `manifest_summary`, `invocation_summary`, and `ingestion_reconciliation_passed`. The root object must not contain a duplicate top-level `batch_id`; the authoritative batch ID is `manifest_summary.batch_id`.

**Manifest-level validation:**

- `manifest_summary.batch_id` must exactly match the validated DAG batch ID.
- `schema_version` must be listed in `SUPPORTED_MANIFEST_SCHEMA_VERSIONS`.
- `created_at` must be a non-empty ISO-8601 timestamp.
- `files` must be a non-empty list and must not exceed `INGESTION_MAX_MANIFEST_FILE_ENTRIES`.
- Each file entry must be an object with a valid relative `file_key`, `record_count`, `size_bytes`, and 64-character hexadecimal `sha256`.
- File keys must not begin with `/`, must use the configured `S3_SOURCE_PREFIX`, and must end in `.ndjson` (case-insensitive).
- File keys must be unique within the manifest summary.
- `record_count` and `size_bytes` must be non-negative integers within signed 64-bit BIGINT range; booleans are not accepted as integers.
- `version_id` may be omitted or `null`; when supplied, it must be a non-empty string.
- `expected_records_total` must equal the sum of all file-level `record_count` values.

**Invocation-level validation:**

The following counters must all be non-negative BIGINT-compatible integers:

- `files_discovered`
- `files_loaded`
- `files_skipped`
- `files_failed`
- `records_loaded_this_run`
- `records_rejected_this_run`

The code enforces these relationships:

```text
files_discovered = number of manifest file entries
files_loaded + files_skipped + files_failed = files_discovered
files_failed = 0
records_loaded_this_run + records_rejected_this_run <= expected_records_total
ingestion_reconciliation_passed = true
```

It also serializes the complete summary as JSON (`ensure_ascii=True`, UTF-8) and verifies that its encoded size does not exceed `INGESTION_MAX_XCOM_SUMMARY_BYTES`. This bounds the complete manifest inventory travelling through Airflow XCom.

#### RUN_LOG schema and update

Before updating counters, A2.1 checks `INFORMATION_SCHEMA.COLUMNS` and requires these `OPS.RUN_LOG` columns:

`dag_id`, `dag_run_id`, `batch_id`, `status`, `started_at`, `ended_at`, `files_discovered`, `files_loaded`, `files_skipped`, `files_failed`, `records_loaded`, `records_rejected`, `reconciliation_passed`, `error_message`, and `updated_at`.

It then updates the current run's batch ID, file counters, record counters, and `updated_at`, but only where both the DAG identity matches and `status = 'STARTED'`. Exactly one row must be updated. If not, the code reads the persisted status and fails rather than silently recording counters against the wrong execution state.

The update is performed in an explicit Snowflake transaction. Missing required columns or failed RUN_LOG state checks are fail-fast conditions. Snowflake connector/database errors are wrapped as retryable `AirflowException` errors.

### A3 — `a3_run_dbt_build`

**Operator:** `PythonOperator`  
**Callable:** `run_dbt_build()`  
**Command:** `dbt build`

A3 executes the existing dbt project. It does not recreate or install dbt dependencies inside the Airflow task. The dbt CLI is expected to be installed in its own virtual environment so that its package dependencies remain separate from Airflow's dependencies.

Before launching dbt, A3 verifies:

- `DBT_PROJECT_DIR` exists and contains `dbt_project.yml`.
- `DBT_PROFILES_DIR` exists and contains `profiles.yml`.
- `DBT_EXECUTABLE` exists and is executable.

The command is equivalent to:

```bash
dbt build \
  --project-dir <DBT_PROJECT_DIR> \
  --profiles-dir <DBT_PROFILES_DIR> \
  --target-path <run-specific-target-dir> \
  --log-path <run-specific-log-dir> \
  --no-use-colors
```

The executable is called by its configured absolute path rather than relying on the worker's default `PATH`. `stdout` and `stderr` are combined and logged line by line with a `[dbt]` prefix. A run-specific target and log directory is created beneath the system temporary directory:

```text
<temp>/saas_product_analytics_dbt/<sanitized-dag-run-id>/target
<temp>/saas_product_analytics_dbt/<sanitized-dag-run-id>/logs
```

The run ID is sanitized to alphanumeric characters, underscore, period, and hyphen, and truncated to 160 characters.

#### A3 failure classification

- Return code `0`: A3 returns batch ID, command name, return code, and target directory.
- A timeout at the dbt subprocess deadline: non-retryable `AirflowFailException`; inspect the task log and dbt artifacts.
- A process-start `OSError`: non-retryable.
- A non-zero exit whose combined output contains a configured transient connectivity marker: retryable `AirflowException` (one configured retry).
- Other non-zero exits—including deterministic SQL, configuration, and unclassified failures—are non-retryable.

The transient markers include Snowflake connection failures, connection refused/reset/timeout messages, temporary DNS failures, HTTP 502/503/504 responses, and HTTP 429 responses. The check is a text-marker classification of dbt output; it is not a general retry of every dbt failure.

### A4 — `a4_reconcile_and_mark_success`

**Operator:** `PythonOperator`  
**Callable:** `reconcile_and_mark_success()`  
**Snowflake objects:** `OPS.INGESTION_AUDIT`, `RAW.RAW_EVENTS`, `OPS.INGEST_REJECTS`, `INTERMEDIATE.INT_BATCH_RECONCILIATION`, and `OPS.RUN_LOG`

A4 is the final integrity gate. It pulls the A2 summary again and revalidates it before using the manifest inventory. A4 contains two separate reconciliation groups.

#### Check A — Current manifest to storage completeness

Check A is scoped to the current manifest batch and source bucket.

**A1. Exact manifest-to-audit matching**

For each manifest file, A4 expects exactly one matching row in `OPS.INGESTION_AUDIT` for the source bucket and object key. It rejects:

- audit records assigned to the current batch that reference files not declared in the manifest;
- missing or duplicate audit rows for a manifest file;
- a matching audit row assigned to a different batch;
- an audit status other than `LOADED`;
- mismatches in manifest schema version, expected record count, expected file size, SHA-256, or S3 version ID.

**A2/A3. One terminal destination per source-row identity**

A4 combines rows from `RAW.RAW_EVENTS` and `OPS.INGEST_REJECTS` for the current bucket and manifest file keys. The source-row identity is `(source_object_key, source_row_number)`.

For every source file, A4 verifies:

- no source-row identity occurs more than once in Bronze;
- no source-row identity occurs more than once in structural rejects;
- no source-row identity exists in both Bronze and structural rejects;
- the number of distinct Bronze records plus structural rejects equals the manifest's file-level `record_count`.

It then verifies the aggregate equation for the current batch:

```text
current_batch_bronze_records
+ current_batch_structural_rejects
= manifest.expected_records_total
```

This means each manifest-declared source record must have exactly one terminal destination in the checked tables: Bronze or structural reject. A missing row, duplicate identity, cross-table overlap, or per-file/aggregate count mismatch fails A4.

#### Check B — Global Bronze-to-dbt reconciliation

Check B is deliberately **global**, not limited to the current batch. It enumerates every batch represented in `RAW.RAW_EVENTS` and compares its raw count with `INTERMEDIATE.INT_BATCH_RECONCILIATION`.

For every Bronze batch, A4 requires:

1. Exactly one dbt reconciliation row for the batch.
2. The dbt model's `raw_record_count` equals the actual `RAW.RAW_EVENTS` row count.
3. `is_reconciled` is `TRUE` for all reconciliation rows aggregated for that batch.
4. `valid_unique_count`, `business_duplicate_count`, `invalid_count`, and `conflicting_count` are non-null, non-negative integers.
5. The classification equation balances:

   ```text
   valid_unique_count
   + business_duplicate_count
   + invalid_count
   + conflicting_count
   = actual_raw_record_count
   ```

6. `unclassified_record_count` is exactly zero.

Because this check scans all batches in Bronze, an unreconciled historical Bronze batch can prevent the current run from being marked successful. This is an intentional global integrity gate in the code.

If there are no Bronze batches, A4 logs that condition. A zero-Bronze, all-structural-reject batch is still checked by Check A and does not require a dbt reconciliation row.

#### Final RUN_LOG state transition

Only after both Check A and Check B pass does A4 update `OPS.RUN_LOG` for the current `(dag_id, dag_run_id)`. The update is conditional on the row still having `status = 'STARTED'` and sets:

- `status = 'SUCCEEDED'`;
- `ended_at = CURRENT_TIMESTAMP()`;
- `reconciliation_passed = TRUE`;
- `updated_at = CURRENT_TIMESTAMP()`.

Exactly one row should be updated. If no row is updated, A4 reads the persisted status. An already-`SUCCEEDED` row is treated as an idempotent success (`SUCCEEDED_IDEMPOTENT`), covering the case where a worker committed the success update but died before Airflow acknowledged the task. An already-`FAILED` row cannot be overwritten; recovery requires a new controlled replay run.

A4 returns a compact result containing the batch ID, files reconciled, expected record total, current-batch Bronze count, current-batch structural-reject count, number of globally reconciled Bronze batches, and the resulting RUN_LOG status.

Snowflake operational/interface errors are wrapped as retryable `AirflowException` failures. Other Snowflake query, schema, or permission errors are treated as non-retryable `AirflowFailException` failures, with an error message directing operators to check the deployed table/column contract and the A4 role's permissions.

## 6. Task dependency and retry matrix

The tasks are strictly sequential; no parallel branches are defined.

| Task | Operator | Retries | Retry delay | Task execution timeout |
|---|---|---:|---:|---|
| `a0_execution_gate` | `ShortCircuitOperator` | 2 | 30 seconds | Not set explicitly in this DAG. |
| `a1_wait_for_manifest` | `S3KeySensor` | 0 | — | Sensor timeout: 300 seconds. |
| `a2_execute_ingestion` | `PythonOperator` | 2 | 30 seconds | `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` (seconds). |
| `a2_1_validate_ingestion_summary` | `PythonOperator` | 2 | 30 seconds | 2 minutes. |
| `a3_run_dbt_build` | `PythonOperator` | 1 | 60 seconds | `DBT_TASK_TIMEOUT_SECONDS` (seconds). |
| `a4_reconcile_and_mark_success` | `PythonOperator` | 1 | 30 seconds | 15 minutes. |

The configured retry count is the maximum Airflow retry allowance, not a guarantee that every failure is retried. The code deliberately raises `AirflowFailException` for validation, configuration, deterministic, and integrity failures. Those failures are not automatically retried. `AirflowException` is used for selected transient infrastructure/database failures, allowing the configured bounded retries to apply.

## 7. Failure callback and execution status management

The DAG's `default_args` includes `on_failure_callback=mark_run_log_failed`, so the callback is attached as a default failure callback for tasks in this DAG.

When invoked, the callback:

- retrieves the DAG ID, DAG run ID, batch ID, and exception message from the task context;
- replaces null characters in the error text and truncates it to 4,000 characters;
- updates `OPS.RUN_LOG` to `FAILED`, sets `ended_at`, sets `reconciliation_passed = FALSE`, stores the error message, and updates `updated_at`;
- updates only a matching RUN_LOG row whose status is still `STARTED`;
- does not overwrite an already-terminal row.

The callback is deliberately best-effort. If it cannot connect to Snowflake or update RUN_LOG, it logs the failure and does not hide the original task failure. If the callback is invoked more than once after the first update, subsequent calls will find no matching `STARTED` row and leave the terminal state unchanged.

## 8. Environment variables and Airflow connections

The DAG reads the following environment variables. Variables without a listed default are required by the code path that uses them.

### DAG processor / parse-time configuration

| Variable | Required/default | Purpose |
|---|---|---|
| `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` | Required; positive integer | Outer Airflow task timeout for A2. Read while the DAG file is parsed. |
| `DBT_TASK_TIMEOUT_SECONDS` | Required; positive integer | Outer Airflow execution timeout for A3. Read while the DAG file is parsed. |
| `DBT_SUBPROCESS_TIMEOUT_SECONDS` | Required; positive integer and strictly less than `DBT_TASK_TIMEOUT_SECONDS` | Inner dbt subprocess timeout. Read while the DAG file is parsed. |
| `AIRFLOW_ALLOWED_MANIFEST_BUCKET` | Required | Trusted manifest bucket; also used to configure the S3 sensor's bucket name when the DAG is constructed. |

### Airflow worker runtime configuration

| Variable | Required/default | Purpose |
|---|---|---|
| `AIRFLOW_ALLOWED_MANIFEST_BUCKET` | Required | Trusted manifest bucket, checked again by A0/A2. |
| `S3_BUCKET` | Required; must equal `AIRFLOW_ALLOWED_MANIFEST_BUCKET` | Worker-side bucket consistency check in A2. |
| `INGESTION_TIMEOUT_SECONDS` | Required; positive integer and strictly less than `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS` | Inner ingestion subprocess timeout. |
| `INGESTION_SCRIPT_PATH` | `/opt/airflow/scripts/ingestion/ingestion_S3-SF.py` | Location of the existing ingestion script in the task container. |
| `SUPPORTED_MANIFEST_SCHEMA_VERSIONS` | `1.0` | Comma-separated list of accepted manifest schema versions. |
| `INGESTION_MAX_MANIFEST_FILE_ENTRIES` | Required; positive integer | Maximum number of manifest file entries allowed in the summary. |
| `INGESTION_MAX_XCOM_SUMMARY_BYTES` | Required; positive integer | Maximum serialized summary size permitted on the XCom path. |
| `S3_SOURCE_PREFIX` | `source` | Expected leading S3 object-key prefix for manifest file entries. Leading/trailing slashes are normalized by the code. |
| `DBT_PROJECT_DIR` | `/opt/airflow/dbt` | Existing dbt project directory; must contain `dbt_project.yml`. |
| `DBT_PROFILES_DIR` | `/opt/airflow/dbt` | dbt profiles directory; must contain `profiles.yml`. |
| `DBT_EXECUTABLE` | `/home/airflow/dbt-venv/bin/dbt` | Executable dbt CLI path; must exist and be executable. |

### Snowflake connection variables

| Variable | Required | Purpose |
|---|---|---|
| `SNOW_ACCOUNT` | Yes | Snowflake account identifier. |
| `SNOW_DATABASE` | Yes | Database used by the orchestration connection. |
| `SNOW_WAREHOUSE` | Yes | Warehouse used by the orchestration connection. |
| `SNOW_ORCHESTRATOR_USER` | Optional credential set | Preferred dedicated orchestration user. |
| `SNOW_ORCHESTRATOR_PASSWORD` | Optional credential set | Password for the orchestration user. |
| `SNOW_ORCHESTRATOR_ROLE` | Optional credential set | Role for the orchestration user. |
| `SNOW_LOADER_USER` | Fallback credential set | Loader user used when all three loader variables are supplied and no orchestration credential set is selected. |
| `SNOW_LOADER_PASSWORD` | Fallback credential set | Loader password. |
| `SNOW_LOADER_ROLE` | Fallback credential set | Loader role. |
| `SNOW_USER` | Final fallback credential set | General Snowflake user. |
| `SNOW_PASSWORD` | Final fallback credential set | General Snowflake password. |
| `SNOW_ROLE` | Final fallback credential set | General Snowflake role. |

Credential resolution order:

1. If **any** `SNOW_ORCHESTRATOR_*` value is set, all three orchestration values must be set; a partial set fails rather than falling through.
2. Otherwise, if all three `SNOW_LOADER_*` values are set, the loader tuple is used.
3. Otherwise, the `SNOW_USER`, `SNOW_PASSWORD`, and `SNOW_ROLE` tuple is used; the connection helper subsequently fails if any required value is missing.

Passwords and other secrets should be injected through the deployment's secret-management mechanism. They should not be committed to the repository or placed in this README.

### Airflow connections

| Connection ID | Used by | Configuration responsibility |
|---|---|---|
| `aws_default` | A1 `S3KeySensor` | Must provide AWS access sufficient for the sensor to check the manifest object in the configured bucket. |

The Snowflake orchestration connection in this DAG is built directly from environment variables using `snowflake.connector`; it does not use an Airflow Snowflake connection ID.

## 9. Snowflake data contract and permissions

The DAG references these objects in the database selected by `SNOW_DATABASE`:

| Object | Read/write behavior in this DAG |
|---|---|
| `OPS.RUN_LOG` | A0 merges/reads; A2.1 validates schema and updates counters; A4 marks success; failure callback marks failure. |
| `OPS.INGESTION_AUDIT` | A4 reads audit rows and compares file identity and immutable manifest metadata. |
| `RAW.RAW_EVENTS` | A4 reads source-row identities and counts records by batch. |
| `OPS.INGEST_REJECTS` | A4 reads source-row identities and counts structural rejects. |
| `INTERMEDIATE.INT_BATCH_RECONCILIATION` | A4 reads dbt reconciliation results for all Bronze batches. |
| `<SNOW_DATABASE>.INFORMATION_SCHEMA.COLUMNS` | A2.1 reads column metadata to validate the `OPS.RUN_LOG` contract. |

At a minimum, the configured Snowflake role needs the relevant database/schema visibility, `SELECT` access to the objects read above, and the `INSERT`/`UPDATE`/`MERGE` permissions needed for `OPS.RUN_LOG` as applicable to the operations executed by the code. The role also needs access to the configured warehouse. Exact grants should be aligned with the deployed Snowflake ownership and role model.

The DAG uses explicit transaction handling for its Snowflake write operations. A transaction is committed on success and rolled back if an exception occurs; cursors are closed in the transaction helper, and connections are closed by the calling task/callback.

## 10. XCom and task return contracts

| Producer task | XCom / return content | Consumer |
|---|---|---|
| `a2_execute_ingestion` | Full JSON ingestion summary, including `manifest_summary`, `invocation_summary`, and `ingestion_reconciliation_passed`. | A2.1 and A4. |
| `a2_1_validate_ingestion_summary` | Validated batch ID, file counters, record counters, and expected record total. | Available to later tasks if needed; A3/A4 do not rely on this return value. |
| `a3_run_dbt_build` | Batch ID, command (`dbt build`), return code, and target directory. | Airflow task history; A4 does not rely on this return value. |
| `a4_reconcile_and_mark_success` | Reconciliation counts and final RUN_LOG status. | Airflow task history. |

The A2 summary is the key inter-task contract. A2.1 validates it before persisting invocation counts, and A4 validates it again before relying on the manifest inventory.

## 11. Logging and observability

- A0 logs the execution identity and gate result.
- A2 logs the batch and manifest identity, forwards child stderr as `[ingestion]` log lines, and validates the child's JSON output.
- A2.1 logs validated batch/file/record totals and summary byte size.
- A3 forwards dbt output with a `[dbt]` prefix and records the run-specific target directory.
- A4 logs the current-batch producer/terminal counts and the number of globally reconciled Bronze batches.
- The authoritative lifecycle status is maintained in `OPS.RUN_LOG`; Airflow task state and RUN_LOG state should be inspected together during incident investigation.

The code sets `show_return_value_in_logs=False` for A2, A2.1, A3, and A4 so their return values are not automatically printed in the task logs.

## 12. Operational runbook

### Before triggering a batch

1. Confirm that the expected object exists or will be published at `manifests/<batch_id>.json` in the trusted S3 bucket.
2. Confirm that `AIRFLOW_ALLOWED_MANIFEST_BUCKET` is set consistently in the DAG processor and workers.
3. Confirm that the worker's `S3_BUCKET` equals the trusted bucket.
4. Confirm that the `aws_default` Airflow connection can check the S3 object.
5. Confirm that the ingestion script exists at `INGESTION_SCRIPT_PATH` inside the Airflow task container.
6. Confirm that all required timeout and summary-limit variables are valid positive integers and that the nested timeout relationships are satisfied.
7. Confirm that the Snowflake environment variables resolve to a valid user/password/role tuple and that the role can access the required objects.
8. Confirm that the dbt project, `profiles.yml`, and executable are mounted and available at their configured paths.

### Trigger and monitor

1. Trigger `saas_product_usage_analytics_ingestion` manually (or through an external Airflow trigger mechanism).
2. Supply the `batch_id` parameter.
3. Verify A0 passes and creates/recognizes a single `STARTED` RUN_LOG record.
4. Verify A1 detects the manifest before its 300-second sensor timeout.
5. Inspect A2 logs if ingestion fails; stdout must contain the JSON summary on successful exit, while diagnostic output is forwarded from stderr.
6. Verify A2.1 accepts the summary and writes the invocation counters to RUN_LOG.
7. Verify A3 completes `dbt build` successfully.
8. Verify A4 passes current-manifest file/audit checks and the global Bronze/dbt checks.
9. Confirm A4 reports `SUCCEEDED` or `SUCCEEDED_IDEMPOTENT`, and check `OPS.RUN_LOG` for `status = 'SUCCEEDED'` and `reconciliation_passed = TRUE`.

### Recovery principles

- Do not manually change a failed execution back to `STARTED` as a substitute for the code's replay mechanism.
- A0 rejects an already-`FAILED` run identity. Use a new, authorized replay identity with a valid `replay_id` and a meaningful `replay_reason` in `dag_run.conf`.
- Do not blindly retry deterministic ingestion, schema, permission, or SQL errors. The code intentionally classifies many of these as non-retryable.
- If A4 fails its global Check B, investigate the historical Bronze batch and its dbt reconciliation row; rerunning only the current batch will not necessarily resolve a historical integrity failure.

## 13. Troubleshooting guide

| Symptom / failing task | Likely cause indicated by the code | What to check |
|---|---|---|
| DAG import/parse failure | Missing or invalid `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS`, `DBT_TASK_TIMEOUT_SECONDS`, or `DBT_SUBPROCESS_TIMEOUT_SECONDS`; dbt subprocess timeout is not shorter than task timeout. | DAG-processor environment and timeout relationship. |
| A0 fails before the sensor | Missing/invalid `batch_id`, invalid run/replay identity, missing trusted bucket, incomplete Snowflake credentials, RUN_LOG duplicates, or RUN_LOG state is `FAILED`. | Trigger configuration, `AIRFLOW_ALLOWED_MANIFEST_BUCKET`, Snowflake connection variables, and `OPS.RUN_LOG`. |
| A0 skips downstream tasks | The same `(dag_id, dag_run_id)` is already `SUCCEEDED`. | Confirm that the existing RUN_LOG row belongs to the intended execution; trigger a new run only when a new execution is required. |
| A1 times out | Manifest object did not appear at the derived bucket/key within 300 seconds, or the sensor could not access it. | `manifests/<batch_id>.json`, bucket, AWS connection `aws_default`, and AWS permissions. |
| A2 reports bucket mismatch | Worker `S3_BUCKET` differs from `AIRFLOW_ALLOWED_MANIFEST_BUCKET`. | Worker environment configuration. |
| A2 cannot start script | `INGESTION_SCRIPT_PATH` is incorrect or the script is not mounted in the task container. | Container mount and file permissions/path. |
| A2 times out | `INGESTION_TIMEOUT_SECONDS` is too low for the workload or the subprocess is stuck. | Child logs, worker resources, and inner/outer timeout settings. |
| A2 rejects exit code or JSON | Child returned a non-retryable code, unexpected signal, or malformed stdout. | Ingestion script's exit-code contract; ensure stdout contains only the JSON summary and diagnostics go to stderr. |
| A2.1 rejects summary | Manifest/invocation field missing, mismatched batch ID, unsupported schema version, duplicate/invalid file key, invalid checksum/count/size, inconsistent counters, failed ingestion reconciliation flag, or oversized XCom summary. | Child JSON summary, manifest, supported versions, prefix, and summary-size limits. |
| A2.1 cannot update RUN_LOG | Required RUN_LOG column missing, row is not uniquely `STARTED`, or Snowflake operation failed. | `OPS.RUN_LOG` schema, run identity, and Snowflake permissions/connectivity. |
| A3 cannot find dbt files/executable | dbt project/profile not mounted or the dedicated dbt executable path is wrong. | `DBT_PROJECT_DIR`, `DBT_PROFILES_DIR`, `DBT_EXECUTABLE`, and container image/mounts. |
| A3 fails with connectivity marker | dbt output matched one of the configured transient markers. | Snowflake availability, network/DNS, warehouse and profile connectivity. One bounded retry is configured. |
| A3 fails without connectivity marker | Deterministic SQL, model, configuration, or unclassified dbt failure. | Full `[dbt]` task log and dbt artifacts; these failures are not automatically retried. |
| A4 Check A fails | Manifest and audit metadata differ, there are extra/missing audit rows, or terminal row accounting is incomplete/duplicated/overlapping. | `OPS.INGESTION_AUDIT`, `RAW.RAW_EVENTS`, `OPS.INGEST_REJECTS`, source keys, row numbers, and manifest metadata. |
| A4 Check B fails | Any Bronze batch lacks exactly one dbt reconciliation row, has a raw-count mismatch, a false reconciliation flag, an unbalanced classification equation, or non-zero unclassified records. | `RAW.RAW_EVENTS` and `INTERMEDIATE.INT_BATCH_RECONCILIATION` for every Bronze batch, not just the current batch. |
| Failure callback does not update RUN_LOG | Callback is best-effort; no `STARTED` row matched or the callback could not connect/update Snowflake. | Original task error, callback log lines, and the persisted RUN_LOG state. |

## 14. Deployment checklist

- [ ] DAG file is present in the Airflow DAGs directory and imports successfully.
- [ ] Required Airflow providers and `snowflake-connector-python` are installed in the Airflow runtime.
- [ ] `aws_default` exists and can access the trusted manifest bucket.
- [ ] The DAG processor has `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS`, `DBT_TASK_TIMEOUT_SECONDS`, `DBT_SUBPROCESS_TIMEOUT_SECONDS`, and `AIRFLOW_ALLOWED_MANIFEST_BUCKET` configured.
- [ ] All workers have the required ingestion, bucket, Snowflake, summary-limit, and dbt environment variables.
- [ ] `INGESTION_TIMEOUT_SECONDS` is less than `AIRFLOW_A2_EXECUTION_TIMEOUT_SECONDS`.
- [ ] `DBT_SUBPROCESS_TIMEOUT_SECONDS` is less than `DBT_TASK_TIMEOUT_SECONDS`.
- [ ] The ingestion script is mounted at the configured path.
- [ ] The dbt project and profiles are mounted and the dedicated dbt executable is executable.
- [ ] Snowflake objects and required columns exist in the configured database.
- [ ] The orchestration Snowflake role has the required read/write permissions.
- [ ] A test batch has been run end-to-end and both current-batch and global reconciliation have passed.

## 15. Scope and implementation boundaries

This README documents the Airflow DAG only. It does not claim that the DAG itself:

- generates the synthetic SaaS events;
- publishes source files or creates the manifest;
- parses the manifest or downloads/validates source files;
- performs the actual Snowflake file loading;
- defines dbt models or their SQL transformations;
- creates the Snowflake schemas/tables or grants;
- provisions the Airflow deployment, AWS connection, containers, or dbt virtual environment.

Those responsibilities may exist elsewhere in the project, but they are not implemented by this DAG source. The DAG's responsibility is to validate execution identity, coordinate the existing ingestion and dbt components, maintain RUN_LOG lifecycle state, and independently verify the stated reconciliation contracts before marking the run successful.
