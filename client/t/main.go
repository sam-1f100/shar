package main

import (
	"fmt"
	"strings"

	"github.com/antchfx/xmlquery"
	"github.com/antchfx/xpath"
)

const d = `
<?xml version="1.0" encoding="UTF-8"?>
<altbpmn:definitions xmlns:altbpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" xmlns:modeler="http://camunda.org/schema/modeler/1.0" id="Definitions_1ghx6ki" targetNamespace="http://bpmn.io/schema/bpmn" exporter="Camunda Modeler" exporterVersion="5.34.0" modeler:executionPlatform="Camunda Cloud" modeler:executionPlatformVersion="1.1.0">
  <altbpmn:process id="SimpleProcess" name="WorkflowDemo" isExecutable="true">
    <altbpmn:documentation>The process documentation for simple process</altbpmn:documentation>
    <altbpmn:startEvent id="StartEvent" name="StartEvent">
      <altbpmn:extensionElements>
        <zeebe:ioMapping>
          <zeebe:output source="= 32768" target="carried" />
          <zeebe:output source="= 42" target="processVar" />
          <zeebe:output source="blowUp" target="blowUp" />
          <zeebe:output source="pId" target="pId" />
        </zeebe:ioMapping>
      </altbpmn:extensionElements>
      <altbpmn:outgoing>Flow_1f45p7m</altbpmn:outgoing>
    </altbpmn:startEvent>
    <altbpmn:sequenceFlow id="Flow_1f45p7m" sourceRef="StartEvent" targetRef="Step1" />
    <altbpmn:sequenceFlow id="Flow_0ot1m1x" sourceRef="Step1" targetRef="EndEvent" />
    <altbpmn:serviceTask id="Step1" name="Simple Step">
      <altbpmn:extensionElements>
        <zeebe:taskDefinition type="SimpleProcess" />
        <zeebe:ioMapping>
          <zeebe:input source="= carried" target="carried" />
          <zeebe:input source="= processVar" target="localVar" />
          <zeebe:input source="= blowUp" target="blowUp" />
          <zeebe:input source="= pId" target="pId" />
        </zeebe:ioMapping>
      </altbpmn:extensionElements>
      <altbpmn:incoming>Flow_1f45p7m</altbpmn:incoming>
      <altbpmn:outgoing>Flow_0ot1m1x</altbpmn:outgoing>
    </altbpmn:serviceTask>
    <altbpmn:endEvent id="EndEvent" name="EndEvent">
      <altbpmn:extensionElements>
        <zeebe:ioMapping>
          <zeebe:output source="=carried" target="carried" />
          <zeebe:output source="=processVar" target="processVar" />
          <zeebe:output source="=pId" target="pId" />
        </zeebe:ioMapping>
      </altbpmn:extensionElements>
      <altbpmn:incoming>Flow_0ot1m1x</altbpmn:incoming>
    </altbpmn:endEvent>
  </altbpmn:process>
  <bpmndi:BPMNDiagram id="BPMNDiagram_1">
    <bpmndi:BPMNPlane id="BPMNPlane_1" bpmnElement="SimpleProcess">
      <bpmndi:BPMNShape id="Event_1lg507v_di" bpmnElement="StartEvent">
        <dc:Bounds x="152" y="102" width="36" height="36" />
        <bpmndi:BPMNLabel>
          <dc:Bounds x="144" y="145" width="52" height="14" />
        </bpmndi:BPMNLabel>
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Activity_0fhwgrf_di" bpmnElement="Step1">
        <dc:Bounds x="250" y="80" width="100" height="80" />
        <bpmndi:BPMNLabel />
      </bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Event_18s5wne_di" bpmnElement="EndEvent">
        <dc:Bounds x="402" y="102" width="36" height="36" />
        <bpmndi:BPMNLabel>
          <dc:Bounds x="397" y="145" width="48" height="14" />
        </bpmndi:BPMNLabel>
      </bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="Flow_1f45p7m_di" bpmnElement="Flow_1f45p7m">
        <di:waypoint x="188" y="120" />
        <di:waypoint x="250" y="120" />
      </bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="Flow_0ot1m1x_di" bpmnElement="Flow_0ot1m1x">
        <di:waypoint x="350" y="120" />
        <di:waypoint x="402" y="120" />
      </bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</altbpmn:definitions>
`

func main() {
	nsMap := map[string]string{
		"bpmn":  "http://www.omg.org/spec/BPMN/20100524/MODEL",
		"zeebe": "http://camunda.org/schema/zeebe/1.0",
	}

	doc, err := xmlquery.Parse(strings.NewReader(d))
	if err != nil {
		panic(err)
	}
	expr, _ := xpath.CompileWithNS("//bpmn:extensionElements", nsMap)
	node := xmlquery.QuerySelector(doc, expr)
	fmt.Println(node)
}
