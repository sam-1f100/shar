package parser

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/antchfx/xmlquery"
	"gitlab.com/shar-workflow/shar/model"
)

func parseZeebeExtensions(doc *xmlquery.Node, modelElement interface{}, i *xmlquery.Node) error {
	switch el := modelElement.(type) {
	case *model.Element:
		if x, err := selectElement(i, "bpmn:extensionElements"); err != nil {
			return fmt.Errorf("selecting extension elements: %w", err)
		} else if x != nil {
			//Task Definitions
			if e, err := selectElement(x, "zeebe:taskDefinition/@type"); err != nil {
				return fmt.Errorf("selecting task definition type: %w", err)
			} else if e != nil {
				el.Execute = e.InnerText()
			}
			if e, err := selectElement(x, "zeebe:taskDefinition/@retries"); err != nil {
				return fmt.Errorf("selecting task definition retries: %w", err)
			} else if e != nil {
				retries, err := strconv.ParseUint(e.InnerText(), 10, 32)
				if err != nil {
					return fmt.Errorf("'retries' parse uint32 conversion error: %w", err)
				}
				el.RetryBehaviour = &model.DefaultTaskRetry{
					Number:          uint32(retries), //nolint:gosec
					Strategy:        0,
					InitMilli:       0,
					IntervalMilli:   0,
					MaxMilli:        0,
					DefaultExceeded: nil,
				}
			}
			if e, err := selectElement(x, "zeebe:calledElement/@processId"); err != nil {
				return fmt.Errorf("selecting called element process id: %w", err)
			} else if e != nil {
				el.Execute = e.InnerText()
			}
			if e, err := selectElement(x, "zeebe:calledElement/@processId"); err != nil {
				return fmt.Errorf("selecting called element process id: %w", err)
			} else if e != nil {
				el.Execute = e.InnerText()
			}
			//Form Definitions
			if fk, err := selectElement(x, "zeebe:formDefinition/@formKey"); err != nil {
				return fmt.Errorf("selecting form definition form key: %w", err)
			} else if fk != nil {
				fullName := strings.Split(fk.InnerText(), ":")
				name := fullName[len(fullName)-1]
				el.Execute = name
			}

			//Assignment Definition
			if e, err := selectElement(x, "zeebe:assignmentDefinition/@assignee"); err != nil {
				return fmt.Errorf("selecting assignment definition assignee: %w", err)
			} else if e != nil {
				el.Candidates = e.InnerText()
			}

			//Assignment Definition
			if e, err := selectElement(x, "zeebe:assignmentDefinition/@candidateGroups"); err != nil {
				return fmt.Errorf("selecting assignment definition candidate groups: %w", err)
			} else if e != nil {
				el.CandidateGroups = e.InnerText()
			}

			//Messages
			if e, err := selectElement(x, "zeebe:subscription/@correlationKey"); err != nil {
				return fmt.Errorf("selecting subscription correlation key: %w", err)
			} else if e != nil {
				el.Execute = e.InnerText()
			}

			//Input/Output
			if e, err := selectElement(x, "zeebe:ioMapping"); err != nil {
				return fmt.Errorf("selecting io mapping: %w", err)
			} else if e != nil {
				if o, err := selectElements(e, "zeebe:output"); err != nil {
					return fmt.Errorf("selecting io mapping outputs: %w", err)
				} else if o != nil {
					el.OutputTransform = make(map[string]string)
					for _, j := range o {
						el.OutputTransform[j.SelectAttr("target")] = j.SelectAttr("source")
					}
				}
				inputElems, err := selectElements(e, "zeebe:input")
				if err != nil {
					return fmt.Errorf("selecting io mapping inputs: %w", err)
				}
				if o := inputElems; o != nil {
					el.InputTransform = make(map[string]string)
					for _, j := range o {
						el.InputTransform[j.SelectAttr("target")] = j.SelectAttr("source")
					}
				}
			}
			//<zeebe:loopCharacteristics inputCollection="=a" inputElement="b" outputCollection="c" outputElement="=d" />
			if e, err := selectElement(x, "zeebe:loopCharacteristics"); err != nil {
				return fmt.Errorf("selecting loop characteristics: %w", err)
			} else if e != nil {
				el.Iteration = &model.Iteration{}
				if e, err := selectElement(x, "zeebe:loopCharacteristics/@inputCollection"); err != nil {
					return fmt.Errorf("selecting loop characteristics input collection: %w", err)
				} else if e != nil {
					el.Iteration.Collection = e.InnerText()
				}
				if e, err := selectElement(x, "zeebe:loopCharacteristics/@inputElement"); err != nil {
					return fmt.Errorf("selecting loop characteristics input element: %w", err)
				} else if e != nil {
					el.Iteration.Iterator = e.InnerText()
				}
				if e, err := selectElement(x, "zeebe:loopCharacteristics/@outputCollection"); err != nil {
					return fmt.Errorf("selecting loop characteristics output collection: %w", err)
				} else if e != nil {
					el.Iteration.CollateAs = e.InnerText()
				}
				if e, err := selectElement(x, "zeebe:loopCharacteristics/@outputElement"); err != nil {
					return fmt.Errorf("selecting loop characteristics output element: %w", err)
				} else if e != nil {
					el.Iteration.CollateFrom = e.InnerText()
				}
				if e, err := selectElement(x, "../bpmn:completionCondition"); err != nil {
					return fmt.Errorf("selecting completion condition: %w", err)
				} else if e != nil {
					el.Iteration.CollateFrom = e.InnerText()
				}
			}

			// <zeebe:calledElement propagateAllChildVariables="true" propagateAllParentVariables="true" />
			if e, err := selectElement(x, "zeebe:calledElement"); err != nil {
				return fmt.Errorf("selecting called element: %w", err)
			} else if e != nil {
				el.CallBehavior = &model.CallBehavior{}
				if e, err := selectElement(x, "zeebe:calledElement/@propagateAllParentVariables"); err != nil {
					return fmt.Errorf("selecting called element propagate all parent variables: %w", err)
				} else if e != nil {
					v, err := strconv.ParseBool(e.InnerText())
					if err != nil {
						return fmt.Errorf("parse propagateAllParentVariables: %w", err)
					}
					el.CallBehavior.SendAllParentVariables = v
				}
				if e, err := selectElement(x, "zeebe:calledElement/@propagateAllChildVariables"); err != nil {
					return fmt.Errorf("selecting called element propagate all child variables: %w", err)
				} else if e != nil {
					v, err := strconv.ParseBool(e.InnerText())
					if err != nil {
						return fmt.Errorf("parse propagateAllChildVariables: %w", err)
					}
					el.CallBehavior.ReturnAllChildVariables = v
				}
			}
		}
	case *model.CatchError:
		if x, err := selectElement(i, "bpmn:extensionElements"); err != nil {
			return fmt.Errorf("selecting extension elements: %w", err)
		} else if x != nil {
			if e, err := selectElement(x, "zeebe:ioMapping"); err != nil {
				return fmt.Errorf("selecting io mapping: %w", err)
			} else if e != nil {
				if o, err := selectElements(e, "zeebe:output"); err != nil {
					return fmt.Errorf("selecting io mapping outputs: %w", err)
				} else if o != nil {
					el.OutputTransform = make(map[string]string)
					for _, j := range o {
						el.OutputTransform[j.SelectAttr("target")] = j.SelectAttr("source")
					}
				}
			}
		}
	case *model.Timer:
		if x, err := selectElement(i, "bpmn:extensionElements"); err != nil {
			return fmt.Errorf("selecting extension elements: %w", err)
		} else if x != nil {
			if e, err := selectElement(x, "zeebe:ioMapping"); err != nil {
				return fmt.Errorf("selecting io mapping: %w", err)
			} else if e != nil {
				if o, err := selectElements(e, "zeebe:output"); err != nil {
					return fmt.Errorf("selecting io mapping outputs: %w", err)
				} else if o != nil {
					el.OutputTransform = make(map[string]string)
					for _, j := range o {
						el.OutputTransform[j.SelectAttr("target")] = j.SelectAttr("source")
					}
				}
			}
		}
	}
	return nil
}
