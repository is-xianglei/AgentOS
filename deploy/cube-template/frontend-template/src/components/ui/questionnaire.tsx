import type { ComponentProps } from "react"
import { Questionnaire as Primitive } from "@shadcn/react/questionnaire"
import { cn } from "cn"

import { Button } from "@/components/ui/button.tsx"
import { Input } from "@/components/ui/input.tsx"
import { Kbd } from "@/components/ui/kbd.tsx"

function Questionnaire({ className, ...props }: ComponentProps<typeof Primitive.Root>) {
  return (
    <Primitive.Root
      data-slot="questionnaire"
      className={cn("flex flex-col gap-4 text-sm", className)}
      {...props}
    />
  )
}

function QuestionnaireItem({ className, ...props }: ComponentProps<typeof Primitive.Item>) {
  return (
    <Primitive.Item
      data-slot="questionnaire-item"
      className={cn("flex min-w-0 flex-col gap-3 disabled:opacity-50", className)}
      {...props}
    />
  )
}

function QuestionnaireTitle({ className, ...props }: ComponentProps<typeof Primitive.Title>) {
  return (
    <Primitive.Title
      data-slot="questionnaire-title"
      className={cn("mb-2 font-heading text-base font-medium", className)}
      {...props}
    />
  )
}

function QuestionnaireDescription({
  className,
  ...props
}: ComponentProps<typeof Primitive.Description>) {
  return (
    <Primitive.Description
      data-slot="questionnaire-description"
      className={cn("text-muted-foreground", className)}
      {...props}
    />
  )
}

function QuestionnaireChoices({
  className,
  ...props
}: ComponentProps<typeof Primitive.Choices>) {
  return (
    <Primitive.Choices
      data-slot="questionnaire-choices"
      className={cn("grid gap-2", className)}
      {...props}
    />
  )
}

function QuestionnaireChoice({
  className,
  ...props
}: ComponentProps<typeof Primitive.Choice>) {
  return (
    <Primitive.Choice
      data-slot="questionnaire-choice"
      className={cn(
        "flex cursor-pointer items-center gap-3 rounded-2xl border px-4 py-3 hover:bg-muted",
        "has-checked:border-primary has-checked:bg-muted has-focus-visible:ring-2 has-focus-visible:ring-ring has-disabled:cursor-not-allowed has-disabled:opacity-50",
        className
      )}
      {...props}
    />
  )
}

function QuestionnaireChoiceInput({
  className,
  ...props
}: ComponentProps<typeof Primitive.ChoiceInput>) {
  return (
    <Primitive.ChoiceInput
      data-slot="questionnaire-choice-input"
      className={cn("size-4 accent-primary", className)}
      {...props}
    />
  )
}

function QuestionnaireError({ className, ...props }: ComponentProps<typeof Primitive.Error>) {
  return (
    <Primitive.Error
      data-slot="questionnaire-error"
      className={cn("text-destructive", className)}
      {...props}
    />
  )
}

const QuestionnaireProgress = Primitive.Progress
const QuestionnaireChoiceLabel = Primitive.ChoiceLabel

function QuestionnaireChoiceShortcut(props: ComponentProps<typeof Primitive.ChoiceShortcut>) {
  return <Primitive.ChoiceShortcut render={<Kbd className="ms-auto" />} {...props} />
}

function QuestionnaireInput(props: ComponentProps<typeof Primitive.Input>) {
  return <Primitive.Input render={<Input />} {...props} />
}

function QuestionnairePrevious({
  children = "上一题",
  ...props
}: ComponentProps<typeof Primitive.Previous>) {
  return (
    <Primitive.Previous render={<Button variant="outline" />} {...props}>
      {children}
    </Primitive.Previous>
  )
}

function QuestionnaireSkip({
  children = "跳过",
  ...props
}: ComponentProps<typeof Primitive.Skip>) {
  return (
    <Primitive.Skip render={<Button variant="ghost" />} {...props}>
      {children}
    </Primitive.Skip>
  )
}

function QuestionnaireNext({
  children = "下一题",
  ...props
}: ComponentProps<typeof Primitive.Next>) {
  return (
    <Primitive.Next render={<Button />} {...props}>
      {children}
    </Primitive.Next>
  )
}

function QuestionnaireSubmit({
  children = "提交",
  ...props
}: ComponentProps<typeof Primitive.Submit>) {
  return (
    <Primitive.Submit render={<Button />} {...props}>
      {children}
    </Primitive.Submit>
  )
}

export {
  Questionnaire,
  QuestionnaireProgress,
  QuestionnaireItem,
  QuestionnaireTitle,
  QuestionnaireDescription,
  QuestionnaireChoices,
  QuestionnaireChoice,
  QuestionnaireChoiceInput,
  QuestionnaireChoiceLabel,
  QuestionnaireChoiceShortcut,
  QuestionnaireInput,
  QuestionnaireError,
  QuestionnairePrevious,
  QuestionnaireSkip,
  QuestionnaireNext,
  QuestionnaireSubmit,
}
