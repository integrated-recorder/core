import { forwardRef, type ButtonHTMLAttributes } from 'react'
import { buttonClasses, type ButtonStyle } from './button-classes'

type Props = ButtonHTMLAttributes<HTMLButtonElement> & ButtonStyle
export const Button = forwardRef<HTMLButtonElement, Props>(function Button({ className, variant, size, ...props }, ref) {
  return <button ref={ref} className={buttonClasses({ className, variant, size })} {...props} />
})
